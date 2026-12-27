/** @file

  Reads objects whose fragments are stored by something other than a stripe.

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
#include "../FragmentEngine.h"
#include "../P_CacheDoc.h"
#include "../StripeSM.h"

#include <algorithm>
#include <cstring>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <utility>
#include <vector>

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int64_t SMALL = 2 * 1024;        ///< Is stored in the head.
constexpr int64_t LARGE = 3 * 1024 * 1024; ///< Has several fragments after the head.

constexpr int64_t WRITE_SIZE = 32 * 1024; ///< Is less than a fragment, so that a large object gets several.

constexpr ink_hrtime POLL_INTERVAL = HRTIME_MSECONDS(5);
constexpr int        MAX_POLLS     = 2000;

/// Keeps fragments in a map, and counts what it is asked to do with them.
class MemoryEngine : public FragmentEngine
{
public:
  enum class Answers {
    AT_ONCE,
    LATER, ///< From the event loop.
    NEVER,
  };

  bool
  try_read(FragmentRead &read) override
  {
    if (answers != Answers::AT_ONCE || read.kind == FragmentKind::EARLIEST) {
      return false;
    }
    _answer(read);
    return true;
  }

  bool
  read(FragmentRead &read) override
  {
    if (on_read) {
      std::exchange(on_read, nullptr)();
    }
    if (answers == Answers::AT_ONCE) {
      _answer(read);
      return true;
    }
    auto *wait   = new Wait(*this, read);
    read.pending = wait;
    read.status  = FragmentStatus::WAITING;
    if (answers == Answers::LATER) {
      wait->event = this_ethread()->schedule_imm(wait);
    }
    return false;
  }

  void
  cancel(FragmentRead &read) override
  {
    if (auto *wait = static_cast<Wait *>(std::exchange(read.pending, nullptr)); wait) {
      ++cancelled;
      if (wait->event) {
        wait->event->cancel_action();
      }
      delete wait;
    } else if (read.status == FragmentStatus::FOUND && read.kind == FragmentKind::EARLIEST) {
      release(read.ref);
    }
    read.status = FragmentStatus::NONE;
  }

  void
  remove(CacheKey const &key, FragmentRef ref) override
  {
    auto const spot = _fragments.find(_id(key));
    REQUIRE(spot != _fragments.end());
    CHECK(spot->second.ref == ref);
    ++removed;
  }

  void
  keep(FragmentRef ref) override
  {
    CHECK(ref);
    ++kept;
  }

  void
  release(FragmentRef ref) override
  {
    CHECK(ref);
    --held;
  }

  void
  store(CacheKey const &key, Ptr<IOBufferData> const &buf)
  {
    _fragments[_id(key)] = {buf, {{_fragments.size() + 1, 0}}};
  }

  Answers               answers     = Answers::AT_ONCE;
  bool                  is_expiring = false;
  CacheKey              missing; ///< Is not found, though it is there.
  std::function<void()> on_read; ///< Is called once, before the next read is answered.
  int                   held      = 0;
  int                   kept      = 0;
  int                   removed   = 0;
  int                   cancelled = 0;

private:
  struct Fragment {
    Ptr<IOBufferData> buf;
    FragmentRef       ref;
  };
  using Id = std::pair<uint64_t, uint64_t>;

  struct Wait : public Continuation {
    Wait(MemoryEngine &engine, FragmentRead &read) : Continuation(read.reader->mutex.get()), _engine(engine), _read(read)
    {
      SET_HANDLER(&Wait::done);
    }

    int
    done(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
    {
      Continuation *reader = _read.reader;
      _read.pending        = nullptr;
      _engine._answer(_read);
      delete this;
      return reader->handleEvent(FRAGMENT_EVENT_READ, nullptr);
    }

    Event *event = nullptr;

  private:
    MemoryEngine &_engine;
    FragmentRead &_read;
  };

  static Id
  _id(CacheKey const &key)
  {
    return {key.b[0], key.b[1]};
  }

  void
  _answer(FragmentRead &read)
  {
    auto const spot = _fragments.find(_id(read.key));
    if (spot == _fragments.end() || read.key == missing) {
      read.status = FragmentStatus::ABSENT;
      return;
    }
    read.status      = FragmentStatus::FOUND;
    read.buf         = spot->second.buf;
    read.ref         = spot->second.ref;
    read.is_expiring = is_expiring;
    if (read.kind == FragmentKind::EARLIEST) {
      ++held;
    }
  }

  std::map<Id, Fragment> _fragments;
};

/// An object that is written to the cache, and then copied from its stripe to a MemoryEngine.
class Object : public Continuation
{
public:
  Object(char const *url, int64_t size) : Continuation(new_ProxyMutex()), size(size), _data(new_MIOBuffer(BUFFER_SIZE_INDEX_32K))
  {
    info.create();
    build_hdrs(info, url);
    key = generate_key(info);
  }
  ~Object() override
  {
    info.destroy();
    free_MIOBuffer(_data);
  }

  /// Write the object. All the data of a small one is there from the start, so that it is stored in the head.
  void
  write()
  {
    SCOPED_MUTEX_LOCK(lock, this->mutex, this_ethread());
    _data_reader = _data->alloc_reader();
    _fill();
    SET_HANDLER(&Object::write_next);
    cacheProcessor.open_write(this, &key, CacheAlternateWrite::add());
  }

  int
  write_next(int event, void *data)
  {
    if (event == CACHE_EVENT_OPEN_WRITE) {
      _vc = static_cast<CacheVConnection *>(data);
      HTTPInfo stored; // The cache takes this over.
      stored.copy(&info);
      cache_set_http_info(_vc, &stored);
      _vio = _vc->do_io_write(this, size, _data_reader);
    } else if (event == VC_EVENT_WRITE_COMPLETE) {
      _vc->do_io_close();
      is_written = true;
    } else {
      REQUIRE(event == VC_EVENT_WRITE_READY);
      _fill();
      _vio->reenable();
    }
    return EVENT_CONT;
  }

  /// Copy the fragments, starting with the head. The caller holds the lock of this.
  void
  copy_to(MemoryEngine &engine)
  {
    _engine      = &engine;
    _read.reader = this;
    _read.key    = key.hash;
    SET_HANDLER(&Object::copy_next);
    if (stripe()->stripe_engine.read(_read)) {
      copy_next(FRAGMENT_EVENT_READ, nullptr);
    }
  }

  int
  copy_next(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    do {
      if (_read.status == FragmentStatus::ABSENT) {
        is_copied = true;
        return EVENT_DONE;
      }
      REQUIRE(_read.status == FragmentStatus::FOUND);
      Doc *doc = reinterpret_cast<Doc *>(_read.buf->data());
      _engine->store(_read.key, _read.buf);
      fragments.push_back(_read.key);
      CacheKey next;
      if (_read.kind == FragmentKind::HEAD) {
        CacheAlternateVector alternates;
        REQUIRE(alternates.attach(*alternate_codec(doc->doc_type), doc->hdr(), doc->hlen, _read.buf.get()) == doc->hlen);
        next = alternates.get(0)->object_key();
        if (next == doc->key) {
          is_copied = true;
          return EVENT_DONE;
        }
      } else {
        next_CacheKey(&next, &_read.key);
      }
      _read        = FragmentRead();
      _read.key    = next;
      _read.kind   = FragmentKind::BODY;
      _read.reader = this;
    } while (stripe()->stripe_engine.read(_read));
    return EVENT_CONT;
  }

  StripeSM *
  stripe() const
  {
    return caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key.hash, key.hostname);
  }

  int64_t               size;
  HTTPInfo              info;
  HttpCacheKey          key;
  std::vector<CacheKey> fragments; ///< The keys, in order.
  bool                  is_written = false;
  bool                  is_copied  = false;

private:
  void
  _fill()
  {
    _n_filled += _data->write(GLOBAL_DATA + _n_filled, std::min(size - _n_filled, WRITE_SIZE));
  }

  int64_t           _n_filled = 0;
  MIOBuffer        *_data;
  IOBufferReader   *_data_reader = nullptr;
  CacheVConnection *_vc          = nullptr;
  VIO              *_vio         = nullptr;
  MemoryEngine     *_engine      = nullptr;
  FragmentRead      _read;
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
      _vio = vc->do_io_read(this, _object.size, _buffer);
      return EVENT_CONT;
    case VC_EVENT_READ_READY:
      _check();
      _vio->reenable();
      return EVENT_CONT;
    case VC_EVENT_READ_COMPLETE:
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

constexpr int  NONE         = -1; ///< No fragment is missing.
constexpr int  HEAD         = 0;
constexpr int  EARLIEST     = 1;
constexpr int  LATER_ONE    = 2;
constexpr bool IS_EXPIRING  = true;
constexpr bool NOT_EXPIRING = false;

using Answers = MemoryEngine::Answers;

struct Case {
  char const *description;
  int64_t     size;
  Answers     answers;
  int         missing; ///< Which fragment is.
  bool        is_expiring;
  int         last_event;
  int         kept;
  int         removed;
};

constexpr Case CASES[] = {
  {"small",                           SMALL, Answers::AT_ONCE, NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"small, later",                    SMALL, Answers::LATER,   NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"large",                           LARGE, Answers::AT_ONCE, NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"large, later",                    LARGE, Answers::LATER,   NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"small, to be kept",               SMALL, Answers::AT_ONCE, NONE,      IS_EXPIRING,  VC_EVENT_READ_COMPLETE,       1, 0},
  {"large, to be kept",               LARGE, Answers::LATER,   NONE,      IS_EXPIRING,  VC_EVENT_READ_COMPLETE,       2, 0},
  {"no head, though a stripe has it", LARGE, Answers::AT_ONCE, HEAD,      NOT_EXPIRING, CACHE_EVENT_OPEN_READ_FAILED, 0, 0},
  {"no head, later",                  SMALL, Answers::LATER,   HEAD,      NOT_EXPIRING, CACHE_EVENT_OPEN_READ_FAILED, 0, 0},
  {"no earliest fragment",            LARGE, Answers::AT_ONCE, EARLIEST,  NOT_EXPIRING, CACHE_EVENT_OPEN_READ_FAILED, 0, 0},
  {"no later fragment",               LARGE, Answers::AT_ONCE, LATER_ONE, NOT_EXPIRING, VC_EVENT_ERROR,               0, 1},
  {"no later fragment, later",        LARGE, Answers::LATER,   LATER_ONE, NOT_EXPIRING, VC_EVENT_ERROR,               0, 1},
};

/// Runs steps in order. Each is repeated until it returns @c true.
class Script : public CacheInit
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    for (Object *object : {&_small, &_large}) {
      _then([=] { return object->write(), true; });
      _then([=] { return object->is_written; });
      _then([=, this] {
        SCOPED_MUTEX_LOCK(lock, object->mutex, this_ethread());
        SCOPED_MUTEX_LOCK(stripe_lock, object->stripe()->mutex, this_ethread());
        if (object->stripe()->open_read(&object->key.hash)) {
          return false;
        }
        object->copy_to(_engine);
        return true;
      });
      _then([=] { return object->is_copied; });
    }
    _then([this] {
      REQUIRE(_small.fragments.size() == 1);
      REQUIRE(_large.fragments.size() >= 4);
      // The entries in the stripe stay, so only the engine can account for what is not found.
      for (int i = 0; i < gnstripes; ++i) {
        gstripes[i]->fragments = &_engine;
      }
      return true;
    });
    for (Case const &test : CASES) {
      _add(test);
    }
    _add_close_while_waiting();
    _add_cancel_while_waiting();
    _add_new_writer();

    SET_HANDLER(&Script::run);
    this_ethread()->schedule_imm(this);
    return 0;
  }

  int
  run(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    if (_steps.empty()) {
      for (int i = 0; i < gnstripes; ++i) {
        gstripes[i]->fragments = &gstripes[i]->stripe_engine;
      }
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

private:
  void
  _then(std::function<bool()> step)
  {
    _steps.push_back(std::move(step));
  }

  void
  _reset(Answers answers)
  {
    _engine.answers     = answers;
    _engine.is_expiring = false;
    _engine.missing     = CacheKey{};
    _engine.kept = _engine.removed = _engine.cancelled = 0;
  }

  void
  _add(Case const &test)
  {
    Object *object = test.size == SMALL ? &_small : &_large;
    _then([=, this] {
      _reset(test.answers);
      _engine.is_expiring = test.is_expiring;
      if (test.missing != NONE) {
        _engine.missing = object->fragments[test.missing];
      }
      _reader = std::make_unique<Reader>(this->mutex.get(), *object);
      _reader->start();
      return true;
    });
    _then([=, this] { return _reader->last_event != 0; });
    _then([=, this] {
      CAPTURE(test.description);
      CHECK(_reader->last_event == test.last_event);
      if (test.last_event == VC_EVENT_READ_COMPLETE) {
        CHECK(_reader->n_read == test.size);
      }
      CHECK(!_reader->found_writer);
      CHECK(_engine.kept == test.kept);
      CHECK(_engine.removed == test.removed);
      CHECK(_engine.held == 0);
      CHECK(_engine.cancelled == 0);
      return true;
    });
  }

  /// A client that closes while a fragment is read is not called again, and the read is cancelled.
  void
  _add_close_while_waiting()
  {
    _then([this] {
      _reset(Answers::AT_ONCE);
      _reader = std::make_unique<Reader>(this->mutex.get(), _large);
      // The head is answered by try_read(), so this is called for the earliest fragment. The next one never comes.
      _engine.on_read = [this] { _engine.on_read = [this] { _engine.answers = Answers::NEVER; }; };
      _reader->start();
      return true;
    });
    _then([this] {
      REQUIRE(_reader->vc != nullptr);
      CHECK(_reader->last_event == 0);
      CHECK(_reader->n_read > 0);
      CHECK(_reader->n_read < LARGE);
      CHECK(_engine.held == 1);
      std::exchange(_reader->vc, nullptr)->do_io_close();
      CHECK(_engine.cancelled == 1);
      CHECK(_engine.held == 0);
      return true;
    });
  }

  /// A client that cancels before the object is open leaves no hold, though one is given after that.
  void
  _add_cancel_while_waiting()
  {
    _then([this] {
      _reset(Answers::LATER);
      _active = ts::Metrics::Gauge::load(cache_rsb.status[static_cast<int>(CacheOpType::Read)].active);
      _reader = std::make_unique<Reader>(this->mutex.get(), _large);
      // The first read is of the head, and the second of the earliest fragment.
      _engine.on_read = [this] { _engine.on_read = [this] { _reader->action->cancel(); }; };
      _reader->start();
      return true;
    });
    _then([this] {
      return ts::Metrics::Gauge::load(cache_rsb.status[static_cast<int>(CacheOpType::Read)].active) == _active && _polls > 0;
    });
    _then([this] {
      CHECK(!_engine.on_read);
      CHECK(_reader->last_event == 0);
      CHECK(_reader->vc == nullptr);
      CHECK(_engine.held == 0);
      return true;
    });
  }

  /// A writer that comes after it was looked for, but before the head is found to be absent, is found all the same.
  void
  _add_new_writer()
  {
    _then([this] {
      _reset(Answers::LATER);
      _engine.missing = _small.key.hash;
      _writer         = std::make_unique<Writer>(this->mutex.get());
      _reader         = std::make_unique<Reader>(this->mutex.get(), _small);
      _engine.on_read = [this] { cacheProcessor.open_write(_writer.get(), &_small.key, CacheAlternateWrite::add()); };
      _reader->start();
      return true;
    });
    // Long enough for the head to be found absent, and less than it takes a read to give up on a writer.
    _then([this] { return _writer->vc != nullptr && _polls >= 10; });
    _then([this] {
      // The writer has written nothing yet, so a read that found it waits.
      CHECK(_reader->last_event == 0);
      _writer->vc->do_io_close(EINVAL);
      return true;
    });
    _then([this] { return _reader->last_event != 0; });
    _then([this] {
      CHECK(_reader->last_event == CACHE_EVENT_OPEN_READ_FAILED);
      return true;
    });
  }

  MemoryEngine                      _engine;
  Object                            _small{"http://engine.example.com/small", SMALL};
  Object                            _large{"http://engine.example.com/large", LARGE};
  std::unique_ptr<Reader>           _reader;
  std::unique_ptr<Writer>           _writer;
  std::deque<std::function<bool()>> _steps;
  int                               _polls  = 0;
  int64_t                           _active = 0; ///< How many reads there were.
};
} // namespace

TEST_CASE("Objects are read from any fragment engine", "[cache][read]")
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new Script);
  this_thread()->execute();
}
