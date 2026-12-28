/** @file

  Stores fragments in memory only.

  @par License

  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
 */

#include "MemoryEngine.h"
#include "P_CacheInternal.h"

#include <algorithm>
#include <memory>
#include <utility>

namespace
{
constexpr int64_t  ENTRY_OVERHEAD = 512;             ///< About what an entry takes besides the fragment.
constexpr uint32_t MAX_SIZE       = 4 * 1024 * 1024; ///< Of the data in a fragment.

/// The heads that were there when a scan began, and how many of them it has come to.
struct Heads {
  std::vector<CacheKey> keys;
  size_t                next = 0;
};
} // end anonymous namespace

bool
MemoryEngine::try_read(FragmentRead &read)
{
  return this->read(read);
}

bool
MemoryEngine::read(FragmentRead &read)
{
  std::lock_guard lock{_mutex};
  auto const      spot = _by_key.find(read.key);
  if (spot == _by_key.end()) {
    read.status = FragmentStatus::ABSENT;
    return true;
  }
  auto const entry = spot->second;
  read.status      = FragmentStatus::FOUND;
  read.found       = entry->fragment;
  read.ref         = {
            .words = {entry->id, 0}
  };
  read.is_from_memory = true;
  if (read.kind == FragmentKind::EARLIEST) {
    this->_touch_rest(read.key);
  }
  this->_touch(entry);
  return true;
}

void
MemoryEngine::cancel(FragmentRead &read)
{
  read.status = FragmentStatus::NONE;
}

int64_t
MemoryEngine::capacity() const
{
  return _capacity;
}

int64_t
MemoryEngine::bytes_used() const
{
  std::lock_guard lock{_mutex};
  return _used;
}

bool
MemoryEngine::has_failed() const
{
  return false;
}

void
MemoryEngine::close()
{
}

FragmentSizes
MemoryEngine::sizes() const
{
  uint32_t const target = target_size ? target_size : static_cast<uint32_t>(cache_config_target_fragment_size);
  return {.target = std::min(target, MAX_SIZE), .max = MAX_SIZE};
}

bool
MemoryEngine::store(FragmentWrite &write)
{
  Entries   added(1);
  Entry    &entry          = added.front();
  Fragment &fragment       = entry.fragment;
  fragment.object_key      = write.object_key;
  fragment.key             = write.key;
  fragment.type            = write.type;
  fragment.object_size     = write.object_size;
  fragment.header_size     = write.header_size;
  fragment.data_offset     = INK_ALIGN(write.header_size, sizeof(uint64_t));
  fragment.data_size       = write.data_size;
  int64_t const block_size = std::max<int64_t>(fragment.data_end(), 1);
  entry.size               = block_size + ENTRY_OVERHEAD;
  write.status             = StoreStatus::FAILED;
  if (entry.size > _capacity) {
    return true;
  }
  // The sizes that IOBuffers are pooled by would waste up to half of the memory.
  fragment.block = new_IOBufferData(BUFFER_SIZE_INDEX_FOR_XMALLOC_SIZE(block_size));
  write.copy_header(fragment.header());
  write.copy_data(fragment.data());
  if (write.alternates && !fragment.decode_alternates(CACHE_DB_VERSION)) {
    return true;
  }
  if (write.pin_time) {
    entry.pinned_until = ink_get_hrtime() + HRTIME_SECONDS(write.pin_time);
  }

  Entries         gone;
  std::lock_guard lock{_mutex};
  if (!this->_make_room(entry.size, gone)) {
    return true;
  }
  entry.id          = ++_last_id;
  _used            += entry.size;
  _by_id[entry.id]  = added.begin();
  if (entry.pinned_until) {
    _pin_ends.emplace(entry.pinned_until, entry.id);
    _pinned.splice(_pinned.begin(), added);
  } else {
    _entries.splice(_entries.begin(), added);
  }
  write.ref = {
    .words = {entry.id, 0}
  };
  write.status = StoreStatus::STORED;
  return true;
}

PublishStatus
MemoryEngine::publish(CacheKey const & /* object_key ATS_UNUSED */, std::initializer_list<FragmentChange> changes)
{
  Entries         gone;
  std::lock_guard lock{_mutex};
  auto const      published = [this](CacheKey const &key) -> uint64_t {
    auto const spot = _by_key.find(key);
    return spot == _by_key.end() ? 0 : spot->second->id;
  };
  if (auto const &first = *changes.begin(); first.needs_old && published(first.key) != first.old.words[0]) {
    return PublishStatus::REFUSED;
  }
  // The old fragment of one change can be the new one of the next, so nothing is dropped before the end.
  std::vector<uint64_t> replaced;
  for (FragmentChange const &change : changes) {
    ink_assert(!change.needs_old || &change == changes.begin());
    uint64_t const old = published(change.key);
    if (!change.ref && old != change.old.words[0]) {
      continue;
    }
    // Without room it can be lost before it is published, and then what it replaces is out of date.
    if (old) {
      this->_unpublish(change.key);
      replaced.push_back(old);
    }
    if (auto const spot = _by_id.find(change.ref.words[0]); spot != _by_id.end()) {
      spot->second->keys.push_back(change.key);
      _by_key[change.key] = spot->second;
    }
  }
  for (uint64_t const id : replaced) {
    if (auto const spot = _by_id.find(id); spot != _by_id.end() && spot->second->keys.empty()) {
      this->_drop(spot->second, gone);
    }
  }
  return PublishStatus::DONE;
}

bool
MemoryEngine::is_behind() const
{
  return false;
}

void
MemoryEngine::remove(CacheKey const &key, FragmentRef ref)
{
  this->publish(key, {
                       {.key = key, .old = ref}
  });
}

bool
MemoryEngine::may_have(CacheKey const &key)
{
  std::lock_guard lock{_mutex};
  return _by_key.contains(key);
}

bool
MemoryEngine::next(FragmentScan &scan)
{
  std::lock_guard lock{_mutex};
  auto           *heads = static_cast<Heads *>(scan.pending);
  if (!heads) {
    scan.pending = heads = new Heads;
    for (auto const &[key, entry] : _by_key) {
      if (entry->fragment.header_size && has_alternates(entry->fragment.type) && entry->fragment.object_key == key) {
        heads->keys.push_back(key);
      }
    }
  }
  while (heads->next < heads->keys.size()) {
    CacheKey const &key = heads->keys[heads->next++];
    if (auto const spot = _by_key.find(key); spot != _by_key.end()) {
      scan.status = FragmentStatus::FOUND;
      scan.key    = key;
      scan.ref    = {
           .words = {spot->second->id, 0}
      };
      scan.found = spot->second->fragment;
      return true;
    }
  }
  delete std::exchange(heads, nullptr);
  scan.pending = nullptr;
  scan.status  = FragmentStatus::ABSENT;
  scan.ref     = {};
  scan.found.clear();
  return true;
}

void
MemoryEngine::cancel(FragmentScan &scan)
{
  delete static_cast<Heads *>(std::exchange(scan.pending, nullptr));
  scan.status = FragmentStatus::NONE;
}

void
MemoryEngine::keep(FragmentRef /* ref ATS_UNUSED */)
{
  // A read already does, so none is ever said to be expiring.
}

void
MemoryEngine::release(FragmentRef /* ref ATS_UNUSED */)
{
  // A hold is only that the rest of the body was used too.
}

bool
MemoryEngine::is_locked_here() const
{
  return false;
}

bool
MemoryEngine::_make_room(int64_t size, Entries &gone)
{
  if (_used + size > _capacity) {
    this->_unpin_expired();
  }
  while (_used + size > _capacity) {
    if (_entries.empty()) {
      return false;
    }
    this->_drop(std::prev(_entries.end()), gone);
  }
  return true;
}

void
MemoryEngine::_drop(Entries::iterator entry, Entries &gone)
{
  for (CacheKey const &key : entry->keys) {
    _by_key.erase(key);
  }
  _by_id.erase(entry->id);
  _used -= entry->size;
  gone.splice(gone.begin(), entry->pinned_until ? _pinned : _entries, entry);
}

void
MemoryEngine::_unpublish(CacheKey const &key)
{
  auto const spot = _by_key.find(key);
  std::erase(spot->second->keys, key);
  _by_key.erase(spot);
}

void
MemoryEngine::_unpin_expired()
{
  auto const end = _pin_ends.upper_bound(ink_get_hrtime());
  for (auto pin = _pin_ends.begin(); pin != end; ++pin) {
    if (auto const spot = _by_id.find(pin->second); spot != _by_id.end()) {
      spot->second->pinned_until = 0;
      _entries.splice(_entries.end(), _pinned, spot->second);
    }
  }
  _pin_ends.erase(_pin_ends.begin(), end);
}

void
MemoryEngine::_touch(Entries::iterator entry)
{
  Entries &entries = entry->pinned_until ? _pinned : _entries;
  entries.splice(entries.begin(), entries, entry);
}

void
MemoryEngine::_touch_rest(CacheKey const &key)
{
  CacheKey next = key;
  while (true) {
    next_CacheKey(&next, &next);
    auto const spot = _by_key.find(next);
    if (spot == _by_key.end()) {
      return;
    }
    this->_touch(spot->second);
  }
}
