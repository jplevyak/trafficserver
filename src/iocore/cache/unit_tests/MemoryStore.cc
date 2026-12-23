/** @file

  A cache store that keeps objects in memory.

  @section license License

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

#include "MemoryStore.h"

#include "../P_CacheInternal.h"
#include "tscore/InkErrno.h"

#include <algorithm>
#include <optional>
#include <utility>

namespace
{
/// The most to move before calling the client, so that clients see a body arrive in parts.
constexpr int64_t CHUNK_SIZE = 32 * 1024;

void *
error(int code)
{
  return reinterpret_cast<void *>(-static_cast<intptr_t>(code));
}

/// A read or a write of an item. It deletes itself after it is closed.
class MemoryVC : public CacheVConnection
{
public:
  MemoryVC(Continuation *cont, std::shared_ptr<MemoryStore::Item> item) : _item(std::move(item))
  {
    mutex = cont->mutex;
    SET_HANDLER(&MemoryVC::main_event);
  }

  MemoryVC(Continuation *cont, MemoryStore *store, CacheKey const &key, CacheAlternateWrite const *write)
    : _item(std::make_shared<MemoryStore::Item>()), _store(store), _key(key)
  {
    mutex = cont->mutex;
    if (write) {
      _write = *write;
    }
    SET_HANDLER(&MemoryVC::main_event);
  }

  VIO *
  do_io_read(Continuation *c, int64_t nbytes, MIOBuffer *buf) override
  {
    return do_io_pread(c, nbytes, buf, 0);
  }

  VIO *
  do_io_pread(Continuation *c, int64_t nbytes, MIOBuffer *buf, int64_t offset) override
  {
    _offset = offset;
    _start(VIO::READ, c, nbytes);
    _vio.set_writer(buf);
    return &_vio;
  }

  VIO *
  do_io_write(Continuation *c, int64_t nbytes, IOBufferReader *buf, bool /* owner ATS_UNUSED */) override
  {
    _start(VIO::WRITE, c, nbytes);
    _vio.set_reader(buf);
    return &_vio;
  }

  void
  do_io_close(int lerrno) override
  {
    if (_store) {
      if (lerrno == -1 && _is_complete()) {
        _commit();
      }
      _store->end_write(_key);
      _store = nullptr;
    }
    _is_closed = true;
    if (!_is_calling) {
      _destroy();
    }
  }

  void
  reenable(VIO * /* vio ATS_UNUSED */) override
  {
    if (!_trigger) {
      _trigger = this_ethread()->schedule_imm_local(this);
    }
  }

  void
  reenable_re(VIO *vio) override
  {
    reenable(vio);
  }

  int
  get_header(void ** /* ptr ATS_UNUSED */, int * /* len ATS_UNUSED */) override
  {
    return -1;
  }

  int
  set_header(void * /* ptr ATS_UNUSED */, int /* len ATS_UNUSED */) override
  {
    return -1;
  }

  int
  get_single_data(void ** /* ptr ATS_UNUSED */, int * /* len ATS_UNUSED */) override
  {
    return -1;
  }

  void
  set_alternate(CacheAlternate alternate, bool is_empty) override
  {
    if (_is_update()) {
      alternate.set_object_key(_write->update_key);
      alternate.set_object_size(is_empty ? 0 : _write->update_size);
    } else {
      CacheKey key;
      rand_CacheKey(&key);
      alternate.set_object_key(key);
      if (is_empty) {
        alternate.set_object_size(0);
      }
    }
    _is_empty       = is_empty;
    _item->metadata = alternate;
  }

  CacheAlternate *
  get_alternate() override
  {
    return &_item->metadata;
  }

  bool
  is_ram_cache_hit() const override
  {
    return true;
  }

  bool
  set_pin_in_cache(time_t t) override
  {
    _pin_in_cache = t;
    return true;
  }

  time_t
  get_pin_in_cache() override
  {
    return _pin_in_cache;
  }

  int64_t
  get_object_size() override
  {
    return static_cast<int64_t>(_item->body.size());
  }

  bool
  has_readers() const override
  {
    return false;
  }

  bool
  is_pread_capable() override
  {
    return true;
  }

  int
  main_event(int /* event ATS_UNUSED */, Event * /* e ATS_UNUSED */)
  {
    _trigger = nullptr;
    if (_vio.op == VIO::READ) {
      _read();
    } else {
      _write_body();
    }
    return EVENT_DONE;
  }

private:
  bool
  _is_update() const
  {
    return _write && _write->mode == CacheAlternateWrite::Mode::UPDATE;
  }

  /// Whether all of the body was written, or the length was not known.
  bool
  _is_complete() const
  {
    return _vio.nbytes == INT64_MAX || _vio.ntodo() == 0;
  }

  void
  _start(int op, Continuation *c, int64_t nbytes)
  {
    _vio.op        = op;
    _vio.nbytes    = nbytes;
    _vio.ndone     = 0;
    _vio.vc_server = this;
    _vio.set_continuation(c);
    if (c) {
      reenable(&_vio);
    }
  }

  void
  _commit()
  {
    bool const has_body = !_item->body.empty();
    if (!has_body && !_is_empty && !_is_update()) {
      return;
    }
    CacheAlternateWrite const *write = _write ? &*_write : nullptr;
    if (!write) {
      _store->commit(_key, write, std::move(_item));
    } else if (!_item->metadata.valid()) {
      _store->commit(_key, write, nullptr);
    } else {
      if (has_body) {
        _item->metadata.set_object_size(static_cast<int64_t>(_item->body.size()));
      }
      _store->commit(_key, write, std::move(_item));
    }
  }

  /// Call the client, which can close this.
  void
  _call(int event)
  {
    _is_calling = true;
    _vio.cont->handleEvent(event, &_vio);
    _is_calling = false;
    if (_is_closed) {
      _destroy();
    }
  }

  void
  _read()
  {
    int64_t const left = static_cast<int64_t>(_item->body.size()) - _offset - _vio.ndone;
    int64_t const n    = std::min({_vio.ntodo(), left, CHUNK_SIZE});
    if (_vio.ntodo() > 0 && left <= 0) {
      _call(VC_EVENT_EOS);
      return;
    }
    if (n > 0) {
      _vio.get_writer()->write(_item->body.data() + _offset + _vio.ndone, n);
      _vio.ndone += n;
    }
    _call(_vio.ntodo() == 0 ? VC_EVENT_READ_COMPLETE : VC_EVENT_READ_READY);
  }

  void
  _write_body()
  {
    IOBufferReader *reader = _vio.get_reader();
    int64_t const   n      = std::min({_vio.ntodo(), reader->read_avail(), CHUNK_SIZE});
    if (n > 0) {
      size_t const size = _item->body.size();
      _item->body.resize(size + n);
      reader->read(_item->body.data() + size, n);
      _vio.ndone += n;
    }
    _call(_vio.ntodo() == 0 ? VC_EVENT_WRITE_COMPLETE : VC_EVENT_WRITE_READY);
  }

  void
  _destroy()
  {
    if (_trigger) {
      _trigger->cancel();
    }
    mutex = nullptr;
    delete this;
  }

  VIO                                _vio;
  std::shared_ptr<MemoryStore::Item> _item;
  int64_t                            _offset  = 0;
  Event                             *_trigger = nullptr;
  MemoryStore                       *_store   = nullptr; ///< Set while this is an open write.
  CacheKey                           _key;
  std::optional<CacheAlternateWrite> _write; ///< Not set for an object without alternates.
  time_t                             _pin_in_cache = 0;
  bool                               _is_empty     = false; ///< The metadata says that there is no body.
  bool                               _is_calling   = false;
  bool                               _is_closed    = false;
};
} // namespace

bool
MemoryStore::is_ready(CacheFragType /* frag_type ATS_UNUSED */) const
{
  return true;
}

MemoryStore::Items
MemoryStore::_items_of(CacheKey const &key)
{
  std::lock_guard lock(_mutex);
  auto const      spot = _entries.find(key);
  return spot == _entries.end() ? Items{} : spot->second.items;
}

Action *
MemoryStore::lookup(Continuation *cont, Object const &object)
{
  bool const is_stored = !_items_of(object.key).empty();
  cont->handleEvent(is_stored ? CACHE_EVENT_LOOKUP : CACHE_EVENT_LOOKUP_FAILED, nullptr);
  return ACTION_RESULT_DONE;
}

Action *
MemoryStore::open_read(Continuation *cont, Object const &object, CacheReadPolicy *policy)
{
  Items const items = _items_of(object.key);
  if (items.empty()) {
    cont->handleEvent(CACHE_EVENT_OPEN_READ_FAILED, error(ECACHE_NO_DOC));
    return ACTION_RESULT_DONE;
  }

  int index = 0;
  if (policy) {
    std::vector<CacheAlternate> alternates;
    for (auto const &item : items) {
      alternates.push_back(item->metadata);
    }
    index = policy->select(alternates);
  }
  if (index < 0) {
    cont->handleEvent(CACHE_EVENT_OPEN_READ_FAILED, error(ECACHE_ALT_MISS));
    return ACTION_RESULT_DONE;
  }
  cont->handleEvent(CACHE_EVENT_OPEN_READ, new MemoryVC(cont, items[index]));
  return ACTION_RESULT_DONE;
}

Action *
MemoryStore::open_write(Continuation *cont, Object const &object, int /* options ATS_UNUSED */, time_t /* pin ATS_UNUSED */)
{
  return _open_write(cont, object.key, nullptr);
}

Action *
MemoryStore::open_write(Continuation *cont, Object const &object, CacheAlternateWrite const &write, time_t /* pin ATS_UNUSED */)
{
  return _open_write(cont, object.key, &write);
}

Action *
MemoryStore::_open_write(Continuation *cont, CacheKey const &key, CacheAlternateWrite const *write)
{
  int code = 0;
  {
    std::lock_guard lock(_mutex);
    Entry          &entry         = _entries[key];
    bool const      is_concurrent = write && write->mode == CacheAlternateWrite::Mode::ADD_CONCURRENT;
    if (entry.writers > 0 && !is_concurrent) {
      code = ECACHE_DOC_BUSY;
    } else if (write && write->mode == CacheAlternateWrite::Mode::UPDATE && entry.items.empty()) {
      code = ECACHE_NO_DOC;
      _entries.erase(key);
    } else {
      ++entry.writers;
    }
  }
  if (code) {
    cont->handleEvent(CACHE_EVENT_OPEN_WRITE_FAILED, error(code));
  } else {
    cont->handleEvent(CACHE_EVENT_OPEN_WRITE, new MemoryVC(cont, this, key, write));
  }
  return ACTION_RESULT_DONE;
}

void
MemoryStore::commit(CacheKey const &key, CacheAlternateWrite const *write, std::shared_ptr<Item> item)
{
  std::lock_guard lock(_mutex);
  Items          &items = _entries[key].items;
  if (!write) {
    items = {std::move(item)};
    return;
  }

  auto spot = items.end();
  if (write->mode == CacheAlternateWrite::Mode::UPDATE) {
    spot = std::find_if(items.begin(), items.end(),
                        [&](auto const &other) { return other->metadata.object_key() == write->update_key; });
  }
  if (!item) {
    if (spot != items.end()) {
      items.erase(spot);
    }
  } else if (spot != items.end()) {
    if (item->body.empty() && item->metadata.object_size() > 0) {
      item->body = (*spot)->body;
    }
    *spot = std::move(item);
  } else {
    items.push_back(std::move(item));
  }
}

void
MemoryStore::end_write(CacheKey const &key)
{
  std::lock_guard lock(_mutex);
  auto const      spot = _entries.find(key);
  if (--spot->second.writers == 0 && spot->second.items.empty()) {
    _entries.erase(spot);
  }
}

Action *
MemoryStore::remove(Continuation *cont, Object const &object)
{
  bool was_stored = false;
  {
    std::lock_guard lock(_mutex);
    if (auto const spot = _entries.find(object.key); spot != _entries.end()) {
      was_stored = !spot->second.items.empty();
      spot->second.items.clear();
      if (spot->second.writers == 0) {
        _entries.erase(spot);
      }
    }
  }
  if (cont) {
    cont->handleEvent(was_stored ? CACHE_EVENT_REMOVE : CACHE_EVENT_REMOVE_FAILED, was_stored ? nullptr : error(ECACHE_NO_DOC));
  }
  return ACTION_RESULT_DONE;
}

Action *
MemoryStore::scan(Continuation *cont, std::string_view /* hostname ATS_UNUSED */, int /* KB_per_second ATS_UNUSED */)
{
  std::vector<std::pair<CacheKey, std::shared_ptr<Item>>> found;
  {
    std::lock_guard lock(_mutex);
    for (auto const &[key, entry] : _entries) {
      for (auto const &item : entry.items) {
        if (item->metadata.valid()) {
          found.emplace_back(key, item);
        }
      }
    }
  }

  cont->handleEvent(CACHE_EVENT_SCAN, nullptr);
  for (auto const &[key, item] : found) {
    CacheAlternate alternate = item->metadata;
    switch (cont->handleEvent(CACHE_EVENT_SCAN_OBJECT, &alternate)) {
    case CACHE_SCAN_RESULT_DELETE: {
      auto const write = CacheAlternateWrite::update(alternate);
      commit(key, &write, nullptr);
      break;
    }
    case CACHE_SCAN_RESULT_DELETE_ALL_ALTERNATES:
      remove(nullptr, {key, CACHE_FRAG_TYPE_HTTP, {}, nullptr});
      break;
    case CACHE_SCAN_RESULT_UPDATE:
      cont->handleEvent(CACHE_EVENT_SCAN_OPERATION_FAILED, nullptr);
      break;
    default:
      break;
    }
  }
  cont->handleEvent(CACHE_EVENT_SCAN_DONE, nullptr);
  return ACTION_RESULT_DONE;
}
