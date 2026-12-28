/** @file

  Objects for tests to write to and read from the cache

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

#pragma once

#include "main.h"
#include "../StripeSM.h"

#include <algorithm>
#include <cstring>
#include <deque>
#include <functional>
#include <string>
#include <utility>
#include <vector>

constexpr int64_t WRITE_SIZE = 32 * 1024; ///< Is less than a fragment, so that a large object gets several.

constexpr ink_hrtime POLL_INTERVAL = HRTIME_MSECONDS(5);
constexpr int        MAX_POLLS     = 2000;

/// One alternate of an object, and what writes it.
class Object : public Continuation
{
public:
  Object(char const *url, int64_t size, char const *content_type = "text/html;charset=utf-8")
    : Continuation(new_ProxyMutex()), url(url), size(size), limit(size)
  {
    info.create();
    build_hdrs(info, url, content_type);
    key = generate_key(info);
    SET_HANDLER(&Object::write_next);
  }
  ~Object() override
  {
    info.destroy();
    free_MIOBuffer(_data);
  }

  /// Write the object. All the data of a small one is there from the start, so that it is stored in the head.
  void
  write(CacheAlternateWrite const &how = CacheAlternateWrite::add())
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    free_MIOBuffer(_data);
    _data        = new_MIOBuffer(BUFFER_SIZE_INDEX_32K);
    _data_reader = _data->alloc_reader();
    _n_filled    = 0;
    _vio         = nullptr;
    last_event   = 0;
    _fill();
    cacheProcessor.open_write(this, &key, how);
  }

  /// Change only the headers of an alternate, or remove it.
  void
  update(CacheAlternate const &alternate, bool is_removed)
  {
    _is_update  = true;
    _is_removed = is_removed;
    write(CacheAlternateWrite::update(alternate));
  }

  /// Let the writer have the rest of the data.
  void
  resume()
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    limit = size;
    _fill();
    _vio->reenable();
  }

  int
  write_next(int event, void *data)
  {
    switch (event) {
    case CACHE_EVENT_OPEN_WRITE:
      _vc = static_cast<CacheVConnection *>(data);
      if (!_is_removed) {
        HTTPInfo stored; // The cache takes this over.
        stored.copy(&info);
        cache_set_http_info(_vc, &stored);
      }
      if (!_is_update) {
        _vio = _vc->do_io_write(this, is_length_known ? size : INT64_MAX, _data_reader);
        return EVENT_CONT;
      }
      _is_update = _is_removed = false;
      break;
    case VC_EVENT_WRITE_READY:
      if (_fill()) {
        _vio->reenable();
        return EVENT_CONT;
      }
      if (is_length_known || _n_filled < size) {
        return EVENT_CONT;
      }
      break;
    default:
      break;
    }
    last_event = event;
    if (_vc) {
      std::exchange(_vc, nullptr)->do_io_close(event == VC_EVENT_ERROR ? EINVAL : -1);
    }
    return EVENT_DONE;
  }

  /// Whether what was started is done, and the cache too.
  bool
  is_done()
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    return last_event != 0 && !stripe()->shard.open_dir.may_be_open(key.hash);
  }

  StripeSM *
  stripe() const
  {
    return stripe_of(caches[CACHE_FRAG_TYPE_HTTP], &key.hash, key.hostname);
  }

  /// Whether the writer waits for data.
  bool
  is_open()
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    return _vio != nullptr;
  }

  std::string           url;
  int64_t               size;
  int64_t               limit;                  ///< How much of the data the writer gets for now.
  bool                  is_length_known = true; ///< Whether the cache is told the size before the data, and not by the close.
  HTTPInfo              info;
  HttpCacheKey          key;
  std::vector<CacheKey> fragments;      ///< The keys, in order.
  int                   last_event = 0; ///< What ended the write.

private:
  bool
  _fill()
  {
    int64_t const n  = _data->write(GLOBAL_DATA + _n_filled, std::min(limit - _n_filled, WRITE_SIZE));
    _n_filled       += n;
    return n > 0;
  }

  int64_t           _n_filled    = 0;
  MIOBuffer        *_data        = new_MIOBuffer(BUFFER_SIZE_INDEX_32K);
  IOBufferReader   *_data_reader = nullptr;
  CacheVConnection *_vc          = nullptr;
  VIO              *_vio         = nullptr;
  bool              _is_update   = false;
  bool              _is_removed  = false;
};

/// Removes an object.
class Remover : public Continuation
{
public:
  explicit Remover(ProxyMutex *mutex) : Continuation(mutex) { SET_HANDLER(&Remover::handle); }

  int
  handle(int event, void * /* data ATS_UNUSED */)
  {
    last_event = event;
    return EVENT_DONE;
  }

  int last_event = 0;
};

/// Reads an object and compares it to what was written.
class Reader : public Continuation
{
public:
  Reader(ProxyMutex *mutex, Object &object) : Continuation(mutex), _object(object), _buffer(new_MIOBuffer(BUFFER_SIZE_INDEX_32K))
  {
    _reader = _buffer->alloc_reader();
    _policy.reset(object.info.request_get(), &_params);
    SET_HANDLER(&Reader::handle);
  }
  ~Reader() override { free_MIOBuffer(_buffer); }

  void
  start()
  {
    action = cacheProcessor.open_read(this, &_object.key, &_policy);
  }

  int
  handle(int event, void *data)
  {
    REQUIRE(last_event == 0);
    switch (event) {
    case CACHE_EVENT_OPEN_READ_RWW:
      found_writer = true;
      return EVENT_CONT;
    case CACHE_EVENT_OPEN_READ:
      vc   = static_cast<CacheVConnection *>(data);
      _vio = offset ? vc->do_io_pread(this, _object.size - offset, _buffer, offset) :
                      vc->do_io_read(this, reads_to_end ? INT64_MAX : _object.size, _buffer);
      return EVENT_CONT;
    case VC_EVENT_READ_READY:
      _check();
      _vio->reenable();
      return EVENT_CONT;
    case VC_EVENT_READ_COMPLETE:
    case VC_EVENT_EOS:
      _check();
      [[fallthrough]];
    default:
      last_event = event;
      if (vc) {
        std::exchange(vc, nullptr)->do_io_close();
      }
      return EVENT_DONE;
    }
  }

  Action           *action       = nullptr;
  CacheVConnection *vc           = nullptr;
  int64_t           n_read       = 0;
  int               last_event   = 0;
  bool              found_writer = false;
  int64_t           offset       = 0;     ///< Where to start. Only a read from the start can be checked.
  bool              reads_to_end = false; ///< Leave it to the cache to say where the body ends.

private:
  void
  _check()
  {
    while (_reader->block_read_avail() > 0) {
      auto const view = _reader->block_read_view();
      REQUIRE(std::memcmp(view.data(), GLOBAL_DATA + n_read, view.size()) == 0);
      n_read += view.size();
      _reader->consume(view.size());
    }
  }

  Object                &_object;
  MIOBuffer             *_buffer;
  IOBufferReader        *_reader;
  VIO                   *_vio = nullptr;
  MockHttpConfigAccessor _params;
  MockReadPolicy         _policy;
};

/// Opens an object for writing and then gives up on it.
class Writer : public Continuation
{
public:
  explicit Writer(ProxyMutex *mutex) : Continuation(mutex) { SET_HANDLER(&Writer::handle); }

  int
  handle(int event, void *data)
  {
    REQUIRE(event == CACHE_EVENT_OPEN_WRITE);
    vc = static_cast<CacheVConnection *>(data);
    return EVENT_DONE;
  }

  CacheVConnection *vc = nullptr;
};

/// Runs steps in order once the cache is ready. Each is repeated until it returns @c true.
class ScriptBase : public CacheInit
{
protected:
  void
  _then(std::function<bool()> step)
  {
    _steps.push_back(std::move(step));
  }

  /// Start. This deletes itself, and ends the test, after the last step.
  void
  _run()
  {
    SET_HANDLER(&ScriptBase::_next);
    this_ethread()->schedule_imm(this);
  }

  int _polls = 0; ///< How often the step was repeated.

private:
  int
  _next(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    if (_steps.empty()) {
      TEST_DONE();
      delete this;
      return EVENT_DONE;
    }
    if (_steps.front()()) {
      _steps.pop_front();
      _polls = 0;
    } else {
      REQUIRE(++_polls < MAX_POLLS);
    }
    this_ethread()->schedule_in(this, _polls ? POLL_INTERVAL : 0);
    return EVENT_CONT;
  }

  std::deque<std::function<bool()>> _steps;
};
