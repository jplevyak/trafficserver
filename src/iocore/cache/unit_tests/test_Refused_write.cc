/** @file

  Checks which writes are refused because of a backlog, and what the cache has of an object when one of two writers is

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

#include "main.h"
#include "stripe_lock_holder.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <list>
#include <memory>
#include <string>
#include <utility>

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int64_t SMALL = 2 * 1024;        ///< Is stored together with the headers.
constexpr int64_t LARGE = 2 * 1024 * 1024; ///< Has several fragments.

constexpr bool REPLACES = true;  ///< The writer that fails is to replace an alternate that is stored.
constexpr bool ADDS     = false; ///< The writer that fails has a new alternate.

constexpr bool IS_CONCURRENT = true;

constexpr int NO_BACKLOG = -AGG_SIZE - 1; ///< With this limit no body data can be queued for the disk.

constexpr ink_hrtime POLL_INTERVAL = HRTIME_MSECONDS(5);
constexpr int        MAX_POLLS     = 2000;

struct RefusedCase {
  char const *description; ///< What the case exercises.
  int64_t     size;        ///< The length of the body whose write is refused.
  bool        is_replaced; ///< Whether that body is to replace another.
};

constexpr RefusedCase CASES[] = {
  {"new alternate",                          SMALL, ADDS    },
  {"replaces an alternate",                  SMALL, REPLACES},
  {"new alternate with several fragments",   LARGE, ADDS    },
  {"replacement that has several fragments", LARGE, REPLACES},
};

/// Writes one alternate of an object, and holds it open until it is told to close.
class Writer : public Continuation
{
public:
  Writer(std::string const &url, char const *content_type, int64_t size) : Continuation(new_ProxyMutex()), size(size)
  {
    info.create();
    build_hdrs(info, url.c_str(), content_type);
    key = generate_key(info);
    SET_HANDLER(&Writer::handle);
  }
  ~Writer() override
  {
    info.destroy();
    free_MIOBuffer(_data);
  }

  void
  open(CacheAlternateWrite const &how)
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    _reader = _data->alloc_reader();
    _data->write(GLOBAL_DATA, size);
    cacheProcessor.open_write(this, &key, how);
  }

  void
  close()
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    // As a user of the cache would have it from a read.
    info.object_key_set(_vc->earliest_key);
    info.object_size_set(size);
    std::exchange(_vc, nullptr)->do_io_close();
  }

  bool
  is_written()
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    return _is_written;
  }

  StripeSM *
  stripe() const
  {
    return caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key.hash, key.hostname);
  }

  /// How many writers the object has.
  int
  n_writers() const
  {
    OpenDir::Lock       lock{this->stripe()->shard.open_dir, key.hash};
    OpenDirEntry const *od = this->stripe()->shard.open_read(key.hash);
    return od ? od->num_writers : 0;
  }

  HTTPInfo     info;
  HttpCacheKey key;
  int64_t      size;

private:
  int
  handle(int event, void *data)
  {
    switch (event) {
    case CACHE_EVENT_OPEN_WRITE: {
      HTTPInfo stored; // The cache takes this over.
      stored.copy(&info);
      _vc = static_cast<CacheVC *>(data);
      cache_set_http_info(_vc, &stored);
      _vc->do_io_write(this, size, _reader);
      break;
    }
    case VC_EVENT_WRITE_READY:
      break;
    default:
      REQUIRE(event == VC_EVENT_WRITE_COMPLETE);
      _is_written = true;
    }
    return EVENT_CONT;
  }

  MIOBuffer      *_data       = new_MIOBuffer(BUFFER_SIZE_INDEX_32K);
  IOBufferReader *_reader     = nullptr;
  CacheVC        *_vc         = nullptr;
  bool            _is_written = false;
};

/// Reads the alternate that a writer has, and compares the body.
class Reader : public Continuation
{
public:
  Reader(ProxyMutex *mutex, Writer &writer) : Continuation(mutex), _writer(writer)
  {
    _reader = _buffer->alloc_reader();
    SET_HANDLER(&Reader::handle);
  }
  ~Reader() override { free_MIOBuffer(_buffer); }

  void
  start()
  {
    _policy.reset(_writer.info.request_get(), &_params);
    cacheProcessor.open_read(this, &_writer.key, &_policy);
  }

  int     last_event   = 0;
  int64_t n_read       = 0;
  int64_t object_size  = -1;
  int     n_alternates = 0;
  bool    is_same      = true; ///< Whether what was read is what was written.

private:
  int
  handle(int event, void *data)
  {
    switch (event) {
    case CACHE_EVENT_OPEN_READ:
      _vc          = static_cast<CacheVC *>(data);
      object_size  = _vc->get_object_size();
      n_alternates = _vc->vector.count();
      _vio         = _vc->do_io_read(this, INT64_MAX, _buffer);
      return EVENT_CONT;
    case VC_EVENT_READ_READY:
      _check();
      _vio->reenable();
      return EVENT_CONT;
    default:
      _check();
      last_event = event;
      if (_vc) {
        std::exchange(_vc, nullptr)->do_io_close();
      }
      return EVENT_DONE;
    }
  }

  void
  _check()
  {
    while (_reader->block_read_avail() > 0) {
      auto const view  = _reader->block_read_view();
      is_same          = is_same && std::memcmp(view.data(), GLOBAL_DATA + n_read, view.size()) == 0;
      n_read          += view.size();
      _reader->consume(view.size());
    }
  }

  Writer                &_writer;
  MIOBuffer             *_buffer = new_MIOBuffer(BUFFER_SIZE_INDEX_32K);
  IOBufferReader        *_reader = nullptr;
  CacheVC               *_vc     = nullptr;
  VIO                   *_vio    = nullptr;
  MockHttpConfigAccessor _params;
  MockReadPolicy         _policy;
};

/// Stores fragments that are not part of any object.
class FragmentWriter : public Continuation
{
public:
  static constexpr uint32_t SIZE = 256 * 1024;

  FragmentWriter() : Continuation(new_ProxyMutex())
  {
    _block = new_IOBufferBlock();
    _block->alloc(iobuffer_size_to_index(SIZE, MAX_BUFFER_SIZE_INDEX));
    _block->fill(SIZE);
    SET_HANDLER(&FragmentWriter::handle);
  }

  /// Returns what is known of it at once.
  StoreStatus
  store(StripeSM *stripe, bool has_readers)
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    FragmentWrite &write = _writes.emplace_back();
    rand_CacheKey(&write.object_key);
    rand_CacheKey(&write.key);
    write.kind        = FragmentKind::BODY;
    write.data        = _block;
    write.data_size   = SIZE;
    write.object_size = SIZE;
    write.has_readers = has_readers;
    write.writer      = this;
    stripe->shard.fragments->store(write);
    return write.status;
  }

  int
  count(StoreStatus status)
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    return std::count_if(_writes.begin(), _writes.end(), [&](FragmentWrite const &write) { return write.status == status; });
  }

private:
  int
  handle(int event, void * /* data ATS_UNUSED */)
  {
    REQUIRE(event == FRAGMENT_EVENT_STORED);
    return EVENT_DONE;
  }

  Ptr<IOBufferBlock>       _block;
  std::list<FragmentWrite> _writes;
};

/// Runs the cases, as steps that are each repeated until they return @c true.
class RefusedWrites : public CacheInit
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    for (RefusedCase const &test : CASES) {
      _add(test);
    }
    _add_backlog_without_lock();
    SET_HANDLER(&RefusedWrites::_next);
    this_ethread()->schedule_imm(this);
    return EVENT_DONE;
  }

private:
  void
  _add(RefusedCase const &test)
  {
    std::string const url     = "http://refused.example.com/" + std::to_string(&test - CASES);
    Writer           &old     = _writers.emplace_back(url, "text/html", SMALL);
    Writer           &refused = _writers.emplace_back(url, "text/html", test.size);
    Writer           &other   = _writers.emplace_back(url, "image/jpeg", SMALL);

    if (test.is_replaced) {
      _open(old);
      _then([&old] { return old.close(), true; });
      _then([&old] { return old.n_writers() == 0; });
    }
    _open(refused, test.is_replaced ? &old : nullptr);
    _open(other);
    _then([&refused] {
      REQUIRE(refused.n_writers() == 2);
      _refuse(refused);
      return true;
    });
    _then([&other] { return other.n_writers() == 1; });
    _then([&other] { return other.close(), true; });
    _then([&other] { return other.n_writers() == 0; });
    _read(other);
    _then([&, this] {
      CAPTURE(test.description);
      CHECK(_reader->last_event == VC_EVENT_EOS);
      CHECK(_reader->n_read == other.size);
      CHECK(_reader->object_size == other.size);
      CHECK(_reader->is_same);
      CHECK(_reader->n_alternates == 1);
      return true;
    });
    _read(refused);
    _then([&, this] {
      CAPTURE(test.description, _reader->object_size, _reader->n_read);
      CHECK(_reader->last_event == CACHE_EVENT_OPEN_READ_FAILED);
      return true;
    });
  }

  /// Fragments that wait for the stripe lock are limited as those in the queue are.
  void
  _add_backlog_without_lock()
  {
    static constexpr int MAX_WAITING = AGG_SIZE / FragmentWriter::SIZE; // What fits if there is to be no backlog.
    _then([this] {
      StripeSM *stripe = gstripes[0];
      REQUIRE(stripe->get_bytes_pending_aggregation() == 0);
      StripeLockHolder holder{stripe->mutex.get()};
      REQUIRE(holder.held());
      int const limit     = std::exchange(cache_config_agg_write_backlog, 0);
      int       n_waiting = 0;
      while (n_waiting <= MAX_WAITING && _fragments.store(stripe, false) == StoreStatus::WAITING) {
        ++n_waiting;
      }
      CHECK(n_waiting > 0);
      CHECK(n_waiting <= MAX_WAITING);
      CHECK(_fragments.count(StoreStatus::FAILED) == 1);
      CHECK(stripe->get_bytes_pending_aggregation() <= AGG_SIZE);
      CHECK(stripe->shard.fragments->is_behind());
      // Someone waits for this one.
      CHECK(_fragments.store(stripe, true) == StoreStatus::WAITING);
      cache_config_agg_write_backlog = limit;
      return true;
    });
    _then([this] { return _fragments.count(StoreStatus::WAITING) == 0; });
    _then([this] {
      CHECK(_fragments.count(StoreStatus::FAILED) == 1);
      CHECK(gstripes[0]->get_bytes_pending_aggregation() == 0);
      return true;
    });
  }

  void
  _then(std::function<bool()> step)
  {
    _steps.push_back(std::move(step));
  }

  void
  _open(Writer &writer, Writer *old = nullptr)
  {
    _then([&writer, old] {
      writer.open(old ? CacheAlternateWrite::update(http_alternate(old->info)) : CacheAlternateWrite::add(IS_CONCURRENT));
      return true;
    });
    _then([&writer] { return writer.is_written(); });
  }

  void
  _read(Writer &writer)
  {
    _then([&writer, this] {
      _reader = std::make_unique<Reader>(this->mutex.get(), writer);
      _reader->start();
      return true;
    });
    _then([this] { return _reader->last_event != 0; });
  }

  /// Close a writer when the disk has fallen too far behind to take its data.
  static void
  _refuse(Writer &writer)
  {
    SCOPED_MUTEX_LOCK(lock, writer.stripe()->mutex,
                      this_ethread()); // So that the close gets this far before the limit is restored.
    int64_t const n_refused = ts::Metrics::Counter::load(cache_rsb.write_backlog_failure);
    int const     limit     = std::exchange(cache_config_agg_write_backlog, NO_BACKLOG);
    writer.close();
    cache_config_agg_write_backlog = limit;
    REQUIRE(ts::Metrics::Counter::load(cache_rsb.write_backlog_failure) == n_refused + 1);
  }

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

  std::list<Writer>                 _writers;
  FragmentWriter                    _fragments;
  std::unique_ptr<Reader>           _reader;
  std::deque<std::function<bool()>> _steps;
  int                               _polls = 0; ///< How often the step was repeated.
};
} // namespace

TEST_CASE("Writes are refused if there is a backlog, and no other writer stores what is refused", "[cache]")
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new RefusedWrites);
  this_thread()->execute();
}
