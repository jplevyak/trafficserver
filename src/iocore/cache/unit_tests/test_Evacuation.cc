/** @file

  Tests that what is to be kept is moved before it is overwritten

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

#include "main.h"
#include "test_objects.h"
#include "../P_CacheDoc.h"
#include "../PreservationTable.h"
#include "../StripeEvacuator.h"
#include "../StripeSM.h"

#include <list>
#include <memory>
#include <string>
#include <unistd.h>

extern int64_t cache_config_ram_cache_cutoff;

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int64_t SMALL = 2 * 1024;        ///< Is stored in the head.
constexpr int64_t LARGE = 3 * 1024 * 1024; ///< Has several fragments after the head.

/// Together these are more than a bucket of the preservation table, so that what is done there is forgotten.
constexpr int64_t PADDING   = 8 * 1024 * 1024;
constexpr int     N_PADDING = 3;

constexpr bool IS_CONCURRENT = true;

/// What happens to the first fragment of the body, besides that it is to be kept.
enum class Meanwhile {
  NOTHING,
  LEFT_AS_READ,      ///< The only reader leaves, and only then is it to be kept, while the disk reads it to be moved.
  LEFT_AS_READ_FULL, ///< The same, when the write buffer has no room for the copy.
  LEFT_AS_QUEUED,    ///< The same, while the copy waits for room in the write buffer.
};

struct MoveCase {
  char const *description;
  int64_t     size;
  Meanwhile   meanwhile;
  int         n_wasted; ///< How many copies are not used.
};

constexpr MoveCase MOVES[] = {
  {"head",                                            SMALL, Meanwhile::NOTHING,           0},
  {"head and body",                                   LARGE, Meanwhile::NOTHING,           0},
  {"the reader leaves while it is read",              LARGE, Meanwhile::LEFT_AS_READ,      0},
  {"the reader leaves while it is read, and no room", LARGE, Meanwhile::LEFT_AS_READ_FULL, 0},
  {"the reader leaves while it is queued",            LARGE, Meanwhile::LEFT_AS_QUEUED,    1},
};

/// Is told when a stripe has written its buffer to disk.
class Flush : public CacheSync
{
public:
  Flush() { SET_HANDLER(&Flush::done); }

  int
  done(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    is_done = true;
    return EVENT_DONE;
  }

  bool is_done = false;
};

class Script : public ScriptBase
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    _stripe = gstripes[0];
    _then([this] {
      // What is read has to come from where it was moved to.
      _cutoff           = std::exchange(cache_config_ram_cache_cutoff, 1);
      _rewrite_max_size = std::exchange(cache_config_alt_rewrite_max_size, 0); // So the first body stays where it is.
      return true;
    });
    for (MoveCase const &test : MOVES) {
      _add(test);
    }
    _add_writer();
    _add_resident_alternate();
    _then([this] {
      cache_config_ram_cache_cutoff     = _cutoff;
      cache_config_alt_rewrite_max_size = _rewrite_max_size;
      return true;
    });
    this->_run();
    return 0;
  }

private:
  /// An object of the stripe that is tested. Each @a name is for another one.
  Object &
  _make(char const *name, int64_t size, char const *content_type = "text/html;charset=utf-8")
  {
    for (int i = 0;; ++i) {
      std::string const url    = "http://evacuation.example.com/" + std::string{name} + "/" + std::to_string(i);
      Object           &object = _objects.emplace_back(url.c_str(), size, content_type);
      if (object.stripe() == _stripe) {
        return object;
      }
      _objects.pop_back();
    }
  }

  void
  _write(Object &object)
  {
    _then([&object] { return object.write(), true; });
    _finish(object);
  }

  void
  _finish(Object &object)
  {
    _then([&object] { return object.is_done(); });
    _then([&object] {
      CHECK(object.last_event == VC_EVENT_WRITE_COMPLETE);
      return true;
    });
  }

  void
  _read(Object &object)
  {
    _then([&, this] {
      _reader = std::make_unique<Reader>(this->mutex.get(), object);
      _reader->start();
      return true;
    });
    _then([this] { return _reader->last_event != 0; });
    _then([&object, this] {
      CHECK(_reader->last_event == VC_EVENT_READ_COMPLETE);
      CHECK(_reader->n_read == object.size);
      return true;
    });
  }

  /// Get what was written to disk, and start again at the front of the stripe.
  void
  _wrap()
  {
    _then([this] {
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      if (!this->_is_idle()) {
        return false;
      }
      if (_stripe->get_agg_buf_pos() > 0) {
        _flush.is_done            = false;
        _stripe->dir_sync_waiting = true;
        _stripe->waiting_dir_sync = &_flush;
        _stripe->aggWrite(EVENT_NONE, nullptr);
      } else {
        _flush.is_done = true;
      }
      return true;
    });
    _then([this] {
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      if (!_flush.is_done || !this->_is_idle()) {
        return false;
      }
      REQUIRE(_stripe->get_agg_buf_pos() == 0);
      _stripe->agg_wrap();
      return true;
    });
  }

  /// Overwrite what was not moved.
  void
  _pad()
  {
    for (int i = 0; i < N_PADDING; ++i) {
      _write(_make(("padding" + std::to_string(_n_padding++)).c_str(), PADDING));
    }
    _then([this] {
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      return this->_is_idle();
    });
  }

  bool
  _is_idle() const
  {
    return !_stripe->is_io_in_progress() && !_stripe->get_pending_writers().head;
  }

  /// Find a fragment that is in the directory.
  FragmentRef
  _find(CacheKey const &key, bool is_head)
  {
    SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
    Dir        dir;
    Dir const *last_collision = nullptr;
    while (_stripe->directory.probe(&key, _stripe, &dir, &last_collision)) {
      if (static_cast<bool>(dir_head(&dir)) == is_head) {
        return StripeEngine::ref_to(dir);
      }
    }
    return {};
  }

  void
  _load(FragmentRead &read, CacheKey const &key, FragmentKind kind)
  {
    _then([&read, key, kind, this] {
      read.key           = key;
      read.kind          = kind;
      read.reader        = &_sleeper;
      read.status        = FragmentStatus::NONE;
      read.is_for_client = false; // A client would not get what is about to be overwritten.
      _stripe->stripe_engine.read(read);
      return true;
    });
    _then([&read] { return !read.is_waiting(); });
    _then([&read] {
      REQUIRE(read.status == FragmentStatus::FOUND);
      return true;
    });
  }

  void
  _add(MoveCase const &test)
  {
    Object &object = _make(std::to_string(&test - MOVES).c_str(), test.size);
    _wrap();
    _write(object);
    _wrap();
    _load(_head, object.key.hash, FragmentKind::HEAD);
    _then([&, this] {
      CAPTURE(test.description);
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      _n_moved     = ts::Metrics::Counter::load(cache_rsb.gc_frags_evacuated);
      _n_fragments = 1;
      _earliest    = {};
      if (test.size == LARGE) {
        CacheAlternateVector alternates;
        Doc                 *doc = reinterpret_cast<Doc *>(_head.buf->data());
        REQUIRE(alternates.attach(*alternate_codec(doc->doc_type), doc->hdr(), doc->hlen, _head.buf.get()) == doc->hlen);
        _earliest_key = alternates.get(0)->object_key();
        for (CacheKey key = _earliest_key; _find(key, _n_fragments == 1); next_CacheKey(&key, &key)) {
          ++_n_fragments;
        }
        REQUIRE(_n_fragments >= 4);
        _earliest = _find(_earliest_key, true);
        this->_keep_earliest(test.meanwhile);
      }
      _stripe->stripe_engine.keep(_head.ref);
      return true;
    });
    _pad();
    _then([&, this] {
      CAPTURE(test.description);
      CHECK(ts::Metrics::Counter::load(cache_rsb.gc_frags_evacuated) - _n_moved == _n_fragments + test.n_wasted);
      CHECK(_find(object.key.hash, true) != _head.ref);
      if (_earliest) {
        CHECK(_find(_earliest_key, true) != _earliest);
        SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
        Dir unused;
        CHECK(!dir_lookaside_probe(&_earliest_key, _stripe, &unused, nullptr));
      }
      _head.buf.clear();
      return true;
    });
    _read(object);
  }

  /// The caller has the stripe lock.
  void
  _keep_earliest(Meanwhile meanwhile)
  {
    Dir const from = StripeEngine::entry_of(_earliest);

    if (meanwhile == Meanwhile::LEFT_AS_READ_FULL || meanwhile == Meanwhile::LEFT_AS_QUEUED) {
      this->_fill_buffer();
    }
    if (meanwhile != Meanwhile::NOTHING) {
      _stripe->get_preserved_dirs().acquire(from, _earliest_key);
    }
    if (meanwhile == Meanwhile::LEFT_AS_READ || meanwhile == Meanwhile::LEFT_AS_READ_FULL) {
      off_t const pos = _stripe->directory.header->write_pos;
      REQUIRE(_stripe->evac_range(pos, pos + EVACUATION_SIZE, !_stripe->directory.header->phase) < 0);
    } else if (meanwhile == Meanwhile::LEFT_AS_QUEUED) {
      int const nbytes       = dir_approx_size(&from);
      _stripe->doc_evacuator = new StripeEvacuator(_stripe, from, nbytes);
      REQUIRE(pread(_stripe->fd, _stripe->doc_evacuator->write.copy->data(), nbytes, _stripe->vol_offset(&from)) == nbytes);
      _stripe->get_preserved_dirs().find(from)->f.done = 1;
      _stripe->io.aiocb.aio_fildes                     = _stripe->fd;
      _stripe->evacuateDocReadDone(AIO_EVENT_DONE, nullptr);
      REQUIRE(_stripe->get_pending_writers().head);
    }
    if (meanwhile != Meanwhile::NOTHING) {
      _stripe->stripe_engine.release(_earliest);
      REQUIRE(!_stripe->get_preserved_dirs().find(from));
    }
    _stripe->stripe_engine.keep(_earliest);
  }

  /// Leave less room in the write buffer than a full fragment needs. The caller has the stripe lock.
  void
  _fill_buffer()
  {
    constexpr uint32_t SIZE = 850 * 1024;

    Ptr<IOBufferBlock> data = make_ptr(new_IOBufferBlock());
    data->alloc(iobuffer_size_to_index(SIZE, MAX_BUFFER_SIZE_INDEX));
    memset(data->start(), 'x', SIZE);
    data->fill(SIZE);
    Queue<StripeWrite, Continuation::Link_link> copied;
    for (FragmentWrite &write : _filling) {
      rand_CacheKey(&write.key);
      write.object_key  = write.key;
      write.kind        = FragmentKind::BODY;
      write.data        = data;
      write.data_size   = SIZE;
      write.object_size = SIZE;
      write.writer      = &_sleeper;
      write.status      = StoreStatus::WAITING;
      REQUIRE(_stripe->add_writer(new StripeWrite(_stripe, &write)));
    }
    _stripe->aggregate_pending_writes(copied);
    REQUIRE(!_stripe->get_pending_writers().head);
    while (StripeWrite *write = copied.dequeue()) {
      eventProcessor.schedule_imm(write, ET_CALL, AIO_EVENT_DONE);
    }
    REQUIRE(!_stripe->is_io_in_progress());
  }

  /// Have the head of @a object moved.
  void
  _move_head(Object &object)
  {
    _then([&object, this] {
      _head.ref = _find(object.key.hash, true);
      REQUIRE(_head.ref);
      SCOPED_MUTEX_LOCK(lock, _stripe->mutex, this_ethread());
      _stripe->stripe_engine.keep(_head.ref);
      return true;
    });
    _pad();
    _then([&object, this] {
      CHECK(_find(object.key.hash, true) != _head.ref);
      return true;
    });
  }

  /// A writer that has read the head replaces it, though it has been moved.
  void
  _add_writer()
  {
    Object &html  = _make("writer", SMALL);
    Object &image = _objects.emplace_back(html.url.c_str(), LARGE, "image/jpeg");
    _wrap();
    _write(html);
    _wrap();
    _then([&image] {
      image.limit = 1;
      image.write();
      return true;
    });
    _then([&image] { return image.is_open(); });
    _move_head(html);
    _then([&image] { return image.resume(), true; });
    _finish(image);
    _read(html);
    _read(image);
  }

  /// A body in a head that a later writer replaces is still found, though it has been moved.
  void
  _add_resident_alternate()
  {
    Object &html  = _make("resident", SMALL);
    Object &image = _objects.emplace_back(html.url.c_str(), LARGE, "image/jpeg");
    _wrap();
    _then([&image] {
      image.limit = 1;
      image.write(CacheAlternateWrite::add(IS_CONCURRENT));
      return true;
    });
    _then([&image] { return image.is_open(); });
    _then([&html] { return html.write(CacheAlternateWrite::add(IS_CONCURRENT)), true; });
    _then([&html] { return html.last_event != 0; });
    _then([&html] {
      CHECK(html.last_event == VC_EVENT_WRITE_COMPLETE);
      return true;
    });
    _then([&html, this] { return static_cast<bool>(_find(html.key.hash, true)); });
    _wrap();
    _move_head(html);
    _then([&image] { return image.resume(), true; });
    _finish(image);
    _read(html);
    _read(image);
  }

  /// Reads are polled for.
  class Sleeper : public Continuation
  {
  public:
    explicit Sleeper(ProxyMutex *mutex) : Continuation(mutex) { SET_HANDLER(&Sleeper::handle); }

    int
    handle(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
    {
      return EVENT_DONE;
    }
  };

  StripeSM               *_stripe = nullptr;
  std::list<Object>       _objects;
  std::unique_ptr<Reader> _reader;
  Sleeper                 _sleeper{this->mutex.get()};
  Flush                   _flush;
  FragmentRead            _head;
  FragmentWrite           _filling[4]; ///< Goes to the write buffer, and is not published.
  FragmentRef             _earliest;
  CacheKey                _earliest_key;
  int                     _n_fragments      = 0;
  int                     _n_padding        = 0;
  int64_t                 _n_moved          = 0; ///< Before the test.
  int64_t                 _cutoff           = 0;
  int                     _rewrite_max_size = 0;
};
} // namespace

TEST_CASE("What is to be kept is moved before it is overwritten", "[cache][evacuation]")
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new Script);
  this_thread()->execute();
}

TEST_CASE("A writer follows the head that it read", "[cache][evacuation]")
{
  FragmentRef const from{
    {1, 0}
  };
  FragmentRef const to{
    {2, 0}
  };
  FragmentRef const other{
    {3, 0}
  };
  OpenDirEntry od{};

  CHECK(od.current(from) == from);
  od.moved_from = from;
  od.moved_to   = to;
  CHECK(od.current(from) == to);
  CHECK(od.current(to) == to);
  CHECK(od.current(other) == other);
}
