/** @file

  A RAM cache in front of an engine that has none.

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

#include "RamCachedEngine.h"

#include "P_CacheAlternateVector.h"
#include "P_CacheHosting.h"
#include "P_CacheInternal.h"
#include "P_RamCache.h"

#include <algorithm>
#include <cstring>
#include <type_traits>
#include <utility>

extern int64_t cache_config_ram_cache_cutoff;

namespace
{
/// The RAM cache has one entry for a key, and replaces it if it has another tag.
constexpr uint64_t TAG_CURRENT = 0;
constexpr uint64_t TAG_STALE   = 1;

/** The part of the capacity that can be written before the engine has to see another read.

    An engine can lose what was not read since most of that was written, or only note a read of what is among the oldest.
 */
constexpr int64_t UNSEEN_PART = 8;
} // end anonymous namespace

/// What is before the header and the data in the RAM cache.
struct RamCachedEngine::Record {
  CacheKey      object_key;
  CacheKey      key;
  FragmentRef   ref;
  uint64_t      object_size;
  int64_t       position; ///< When the engine last saw a read.
  uint32_t      header_size;
  uint32_t      data_size;
  CacheFragType type;
  bool          has_alternates;
  bool          is_encoded; ///< Whether each reader has to decode the alternates, in a copy of its own.

  uint32_t
  data_offset() const
  {
    return sizeof(Record) + INK_ALIGN(header_size, sizeof(uint64_t));
  }

  /// This is at the start of @a block.
  Fragment
  describe(Ptr<IOBufferData> block) const
  {
    Fragment fragment;
    fragment.object_key    = object_key;
    fragment.key           = key;
    fragment.type          = type;
    fragment.object_size   = object_size;
    fragment.header_offset = sizeof(Record);
    fragment.header_size   = header_size;
    fragment.data_offset   = this->data_offset();
    fragment.data_size     = data_size;
    fragment.block         = std::move(block);
    return fragment;
  }
};

/// Waits for the engine on behalf of a reader, and keeps what it finds.
class RamCachedEngine::Fill : public Continuation
{
public:
  Fill(RamCachedEngine *engine, FragmentRead *read, uint64_t count)
    : Continuation(read->reader->mutex.get()), _engine(engine), _read(read), _count(count), _position(engine->_position)
  {
    SET_HANDLER(&Fill::done);
    asked.key           = read->key;
    asked.kind          = read->kind;
    asked.object_size   = read->object_size;
    asked.is_for_client = read->is_for_client;
    asked.reader        = this;
  }

  /// Give the answer to the read, but do not call the reader.
  void
  answer()
  {
    _engine->_keep(asked, _count, _position);
    _read->pending          = nullptr;
    _read->status           = asked.status;
    _read->found            = std::move(asked.found);
    _read->ref              = asked.ref;
    _read->is_from_memory   = asked.is_from_memory;
    _read->was_compressed   = asked.was_compressed;
    _read->is_expiring      = asked.is_expiring;
    _read->had_other_object = asked.had_other_object;
  }

  int
  done(int event, void *data)
  {
    Continuation *reader = _read->reader;
    this->answer();
    delete this;
    return reader->handleEvent(event, data);
  }

  FragmentRead asked;

private:
  RamCachedEngine *_engine;
  FragmentRead    *_read;
  uint64_t         _count;
  int64_t          _position;
};

RamCachedEngine::RamCachedEngine(std::unique_ptr<FragmentEngine> engine, RamCache *ram_cache, CacheVol const *cache_vol)
  : _engine(std::move(engine)), _ram_cache(ram_cache), _cache_vol(cache_vol)
{
}

bool
RamCachedEngine::try_read(FragmentRead &read)
{
  // The caller goes on to read(), which then counts the miss.
  if (this->_find(read, true)) {
    return true;
  }
  int64_t const  position = _position;
  uint64_t const count    = this->_changes_of(read.key).count;
  if (!_engine->try_read(read)) {
    return false;
  }
  this->_keep(read, count, position);
  return true;
}

bool
RamCachedEngine::read(FragmentRead &read)
{
  if (this->_find(read, false)) {
    return true;
  }
  auto *fill = new Fill(this, &read, this->_changes_of(read.key).count);
  if (_engine->read(fill->asked)) {
    fill->answer();
    delete fill;
    return true;
  }
  read.pending = fill;
  read.status  = FragmentStatus::WAITING;
  return false;
}

void
RamCachedEngine::cancel(FragmentRead &read)
{
  if (read.pending) {
    auto *fill = static_cast<Fill *>(std::exchange(read.pending, nullptr));
    _engine->cancel(fill->asked);
    delete fill;
  }
  read.status = FragmentStatus::NONE;
}

int64_t
RamCachedEngine::capacity() const
{
  return _engine->capacity();
}

int64_t
RamCachedEngine::bytes_used() const
{
  return _engine->bytes_used();
}

bool
RamCachedEngine::has_failed() const
{
  return _engine->has_failed();
}

void
RamCachedEngine::close()
{
  _engine->close();
}

FragmentSizes
RamCachedEngine::sizes() const
{
  return _engine->sizes();
}

bool
RamCachedEngine::store(FragmentWrite &write)
{
  _position += write.header_size + write.data_size;
  return _engine->store(write);
}

PublishStatus
RamCachedEngine::publish(CacheKey const &object_key, std::initializer_list<FragmentChange> changes)
{
  PublishStatus const status = _engine->publish(object_key, changes);
  if (status == PublishStatus::DONE) {
    for (FragmentChange const &change : changes) {
      this->_changed(change.key);
    }
  } else if (status == PublishStatus::REFUSED) {
    // The writer may have the old fragment from here.
    this->_changed(changes.begin()->key);
  }
  return status;
}

bool
RamCachedEngine::is_behind() const
{
  return _engine->is_behind();
}

void
RamCachedEngine::remove(CacheKey const &key, FragmentRef ref)
{
  // What is only removed later could be read, and kept, before that.
  if (this->publish(key, {
                           {.key = key, .old = ref}
  }) == PublishStatus::BUSY) {
    _engine->remove(key, ref);
    this->_changed(key);
  }
}

bool
RamCachedEngine::may_have(CacheKey const &key)
{
  return _engine->may_have(key);
}

bool
RamCachedEngine::next(FragmentScan &scan)
{
  return _engine->next(scan);
}

void
RamCachedEngine::cancel(FragmentScan &scan)
{
  _engine->cancel(scan);
}

void
RamCachedEngine::keep(FragmentRef ref)
{
  _engine->keep(ref);
}

void
RamCachedEngine::release(FragmentRef ref)
{
  _engine->release(ref);
}

bool
RamCachedEngine::is_locked_here() const
{
  return _engine->is_locked_here();
}

RamCachedEngine::Changes &
RamCachedEngine::_changes_of(CacheKey const &key)
{
  return _changes[key.slice32(1) % N_CHANGES];
}

/// Look in the RAM cache. @return Whether that gave the answer.
bool
RamCachedEngine::_find(FragmentRead &read, bool will_retry)
{
  Ptr<IOBufferData> block;
  int const         state = _ram_cache->get(&read.key, &block, TAG_CURRENT, will_retry);
  if (state < RAM_HIT_COMPRESS_NONE) {
    return false;
  }
  Record const &record = *reinterpret_cast<Record const *>(block->data());
  if (_position - record.position > _engine->capacity() / UNSEEN_PART) {
    this->_forget(read.key); // Or it would not be replaced by what the engine finds.
    return false;
  }
  Fragment found = record.describe(block);
  if (record.is_encoded && !found.decode_alternates(CACHE_DB_VERSION)) {
    this->_forget(read.key);
    return false;
  }
  read.ref              = record.ref;
  read.found            = std::move(found);
  read.status           = FragmentStatus::FOUND;
  read.is_from_memory   = true;
  read.was_compressed   = state > RAM_HIT_COMPRESS_NONE;
  read.is_expiring      = false;
  read.had_other_object = false;
  return true;
}

bool
RamCachedEngine::_is_worth_keeping(FragmentRead const &read) const
{
  if (read.status != FragmentStatus::FOUND || !read.is_for_client) {
    return false;
  }
  int64_t const cutoff = _cache_vol->ram_cache_cutoff > 0 ? _cache_vol->ram_cache_cutoff : cache_config_ram_cache_cutoff;
  // The reader does not know the size of the object before it has the head.
  uint64_t const size = read.object_size ? read.object_size : read.found.object_size;
  return !cutoff || static_cast<int64_t>(size) < cutoff;
}

/** Add what the engine has found to the RAM cache.

    @param[in] read Is done.
    @param[in] count Of the changes, from before the engine was asked.
    @param[in] position From before the engine was asked.
 */
void
RamCachedEngine::_keep(FragmentRead &read, uint64_t count, int64_t position)
{
  if (!this->_is_worth_keeping(read)) {
    return;
  }
  // Decoded alternates have pointers into their own block, so they have to be encoded to be copied.
  Fragment const      &found = read.found;
  CacheAlternateVector alternates;
  Record               record{.object_key     = found.object_key,
                              .key            = found.key,
                              .ref            = read.ref,
                              .object_size    = found.object_size,
                              .position       = position,
                              .header_size    = found.header_size,
                              .data_size      = found.data_size,
                              .type           = found.type,
                              .has_alternates = found.header_size && has_alternates(found.type),
                              .is_encoded     = false};
  if (record.has_alternates) {
    if (!found.load_alternates(alternates)) {
      return;
    }
    record.header_size = alternates.marshal_length();
    record.is_encoded  = cache_config_ram_cache_compress != 0;
  }

  uint32_t const    size   = record.data_offset() + record.data_size;
  Ptr<IOBufferData> block  = make_ptr(new_IOBufferData(BUFFER_SIZE_INDEX_FOR_XMALLOC_SIZE(size)));
  char             *header = block->data() + sizeof(Record);
  static_assert(std::is_trivially_destructible_v<Record> && sizeof(Record) % sizeof(uint64_t) == 0);
  new (block->data()) Record{record};
  if (record.has_alternates) {
    alternates.marshal(header, static_cast<int>(record.header_size));
  } else if (record.header_size) {
    std::memcpy(header, found.header(), record.header_size);
  }
  std::memcpy(block->data() + record.data_offset(), found.data(), record.data_size);
  if (record.has_alternates && !record.is_encoded && !record.describe(block).decode_alternates(CACHE_DB_VERSION)) {
    return;
  }

  CacheKey        key     = read.key;
  Changes        &changes = this->_changes_of(key);
  std::lock_guard lock{changes.mutex};
  if (changes.count == count) {
    _ram_cache->put(&key, block.get(), size, record.is_encoded, TAG_CURRENT);
  }
}

void
RamCachedEngine::_forget(CacheKey const &key)
{
  _ram_cache->fixup(&key, TAG_CURRENT, TAG_STALE);
}

/// Forget what was found by a key until now, also by reads that are not done yet.
void
RamCachedEngine::_changed(CacheKey const &key)
{
  Changes        &changes = this->_changes_of(key);
  std::lock_guard lock{changes.mutex};
  ++changes.count;
  this->_forget(key);
}
