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
    // Others can join a writer once it has left the lock, and must not change the vector before it is loaded.
    if (auto const *vc = static_cast<CacheVC const *>(read.reader);
        vc->op_type == static_cast<int>(CacheOpType::Write) && !vc->f.overwrite) {
      CHECK(vc->od->reading_vec);
    }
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

  bool
  store(FragmentWrite &write) override
  {
    if (answers == Answers::AT_ONCE) {
      _answer(write);
      return true;
    }
    auto *wait    = new WriteWait(*this, write);
    write.pending = wait;
    write.status  = StoreStatus::WAITING;
    this_ethread()->schedule_imm(wait);
    return false;
  }

  void
  publish(CacheKey const &key, FragmentRef ref, FragmentRef old) override
  {
    CHECK(_stored.contains(ref.words[0]));
    if (old) {
      CHECK(published(key) == old);
    } else {
      CHECK(!published(key));
    }
    _published[_id(key)] = ref;
    publishes.push_back(key);
  }

  bool
  replace(CacheKey const &key, FragmentRef ref, FragmentRef old) override
  {
    if (published(key) != old) {
      return false;
    }
    _published[_id(key)] = ref;
    ++replaced;
    return true;
  }

  bool
  is_behind() const override
  {
    return false;
  }

  bool
  remove(CacheKey const &key, FragmentRef ref) override
  {
    if (published(key) != ref) {
      return false;
    }
    ++removed;
    if (!is_keeping_all) {
      _published.erase(_id(key));
    }
    return true;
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

  /// What is found by a key, if anything.
  FragmentRef
  published(CacheKey const &key) const
  {
    auto const spot = _published.find(_id(key));
    return spot == _published.end() ? FragmentRef{} : spot->second;
  }

  /// Lose a fragment, as a stripe does when it is overwritten.
  void
  lose(CacheKey const &key)
  {
    REQUIRE(_published.erase(_id(key)) == 1);
  }

  size_t
  n_published() const
  {
    return _published.size();
  }

  /// Get the alternates in the head that is found by @a key.
  void
  get_alternates(CacheKey const &key, CacheAlternateVector &alternates) const
  {
    Ptr<IOBufferData> const &buf = _stored.at(published(key).words[0]);
    Doc                     *doc = reinterpret_cast<Doc *>(buf->data());
    REQUIRE(alternates.attach(*alternate_codec(doc->doc_type), doc->hdr(), doc->hlen, buf.get()) == doc->hlen);
  }

  Answers               answers     = Answers::AT_ONCE;
  bool                  is_expiring = false;
  CacheKey              missing;                ///< Is not found, though it is there.
  std::function<void()> on_read;                ///< Is called once, before the next read is answered.
  std::vector<CacheKey> publishes;              ///< The keys that something was published by, in order.
  int                   failing_store  = 0;     ///< Which store fails, counted from 1.
  bool                  is_keeping_all = false; ///< Whether what is removed is still found.
  int                   replaced       = 0;
  int                   writer_reads   = 0; ///< That are not for a client.
  int                   held           = 0;
  int                   kept           = 0;
  int                   removed        = 0;
  int                   cancelled      = 0;

private:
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

  struct WriteWait : public Continuation {
    WriteWait(MemoryEngine &engine, FragmentWrite &write) : Continuation(write.writer->mutex.get()), _engine(engine), _write(write)
    {
      SET_HANDLER(&WriteWait::done);
    }

    int
    done(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
    {
      Continuation *writer = _write.writer;
      _write.pending       = nullptr;
      _engine._answer(_write);
      delete this;
      return writer->handleEvent(FRAGMENT_EVENT_STORED, nullptr);
    }

  private:
    MemoryEngine  &_engine;
    FragmentWrite &_write;
  };

  static Id
  _id(CacheKey const &key)
  {
    return {key.b[0], key.b[1]};
  }

  void
  _answer(FragmentRead &read)
  {
    if (!read.is_for_client) {
      ++writer_reads;
    }
    FragmentRef const ref = published(read.key);
    if (!ref || read.key == missing) {
      read.status = FragmentStatus::ABSENT;
      return;
    }
    read.status      = FragmentStatus::FOUND;
    read.buf         = _stored.at(ref.words[0]);
    read.ref         = ref;
    read.is_expiring = is_expiring;
    if (read.kind == FragmentKind::EARLIEST) {
      ++held;
    }
  }

  void
  _answer(FragmentWrite &write)
  {
    if (failing_store && --failing_store == 0) {
      write.status = StoreStatus::FAILED;
      return;
    }
    Ptr<IOBufferData> buf = make_ptr(new_IOBufferData(iobuffer_size_to_index(write.doc_size(), MAX_BUFFER_SIZE_INDEX), MEMALIGNED));
    Doc              *doc = reinterpret_cast<Doc *>(buf->data());
    write.copy_to(doc);
    REQUIRE((!doc->hlen || CacheVC::unmarshal_alternates(doc, buf)));
    write.ref = {
      {_stored.size() + 1, 0}
    };
    write.status                = StoreStatus::STORED;
    _stored[write.ref.words[0]] = buf;
  }

  std::map<uint64_t, Ptr<IOBufferData>> _stored;
  std::map<Id, FragmentRef>             _published;
};

/// One alternate of an object, and what writes it.
class Object : public Continuation
{
public:
  Object(char const *url, int64_t size, char const *content_type = "text/html;charset=utf-8")
    : Continuation(new_ProxyMutex()), size(size), limit(size)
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
        _vio = _vc->do_io_write(this, size, _data_reader);
        return EVENT_CONT;
      }
      _is_update = _is_removed = false;
      break;
    case VC_EVENT_WRITE_READY:
      if (_fill()) {
        _vio->reenable();
      }
      return EVENT_CONT;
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
  is_done() const
  {
    return last_event != 0 && !stripe()->open_dir.may_be_open(key.hash);
  }

  StripeSM *
  stripe() const
  {
    return caches[CACHE_FRAG_TYPE_HTTP]->key_to_stripe(&key.hash, key.hostname);
  }

  int64_t               size;
  int64_t               limit; ///< How much of the data the writer gets for now.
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
constexpr bool IS_REMOVED   = true;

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
  {"small",                    SMALL, Answers::AT_ONCE, NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"small, later",             SMALL, Answers::LATER,   NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"large",                    LARGE, Answers::AT_ONCE, NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"large, later",             LARGE, Answers::LATER,   NONE,      NOT_EXPIRING, VC_EVENT_READ_COMPLETE,       0, 0},
  {"small, to be kept",        SMALL, Answers::AT_ONCE, NONE,      IS_EXPIRING,  VC_EVENT_READ_COMPLETE,       1, 0},
  {"large, to be kept",        LARGE, Answers::LATER,   NONE,      IS_EXPIRING,  VC_EVENT_READ_COMPLETE,       2, 0},
  {"no head",                  LARGE, Answers::AT_ONCE, HEAD,      NOT_EXPIRING, CACHE_EVENT_OPEN_READ_FAILED, 0, 0},
  {"no head, later",           SMALL, Answers::LATER,   HEAD,      NOT_EXPIRING, CACHE_EVENT_OPEN_READ_FAILED, 0, 0},
  {"no earliest fragment",     LARGE, Answers::AT_ONCE, EARLIEST,  NOT_EXPIRING, CACHE_EVENT_OPEN_READ_FAILED, 0, 1},
  {"no later fragment",        LARGE, Answers::AT_ONCE, LATER_ONE, NOT_EXPIRING, VC_EVENT_ERROR,               0, 1},
  {"no later fragment, later", LARGE, Answers::LATER,   LATER_ONE, NOT_EXPIRING, VC_EVENT_ERROR,               0, 1},
};

/// Runs steps in order. Each is repeated until it returns @c true.
class Script : public CacheInit
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    for (int i = 0; i < gnstripes; ++i) {
      gstripes[i]->fragments = &_engine;
    }
    for (Object *object : {&_small, &_large}) {
      _write(*object);
      _then([=, this] {
        // The head is what is published last.
        std::rotate(_engine.publishes.begin(), _engine.publishes.end() - 1, _engine.publishes.end());
        object->fragments = std::exchange(_engine.publishes, {});
        CHECK(object->fragments[HEAD] == object->key.hash);
        return true;
      });
    }
    _then([this] {
      REQUIRE(_small.fragments.size() == 1);
      REQUIRE(_large.fragments.size() >= 4);
      _engine.is_keeping_all = true;
      return true;
    });
    for (Case const &test : CASES) {
      _add(test);
    }
    _add_close_while_waiting();
    _add_cancel_while_waiting();
    _add_new_writer();

    _then([this] { return _engine.is_keeping_all = false, true; });
    for (Answers answers : {Answers::AT_ONCE, Answers::LATER}) {
      _add_alternates(answers);
      _add_remove(answers);
      _add_failing_store(answers, 1);
      _add_failing_store(answers, 2);
      _add_read_while_writer(answers);
    }
    _then([] {
      // Nothing went to the stripes.
      for (int i = 0; i < gnstripes; ++i) {
        SCOPED_MUTEX_LOCK(lock, gstripes[i]->mutex, this_ethread());
        CHECK(gstripes[i]->directory.entries_used() == 0);
        CHECK(gstripes[i]->get_agg_buf_pos() == 0);
      }
      return true;
    });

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

  /// Write an object, which succeeds.
  void
  _write(Object &object)
  {
    _then([&object] { return object.write(), true; });
    _then([&object] { return object.is_done(); });
    _then([&object] {
      CHECK(object.last_event == VC_EVENT_WRITE_COMPLETE);
      return true;
    });
  }

  /// Read an object, for which the last event is to be @a last_event.
  void
  _read(Object &object, int last_event)
  {
    _then([&, this] {
      _reader = std::make_unique<Reader>(this->mutex.get(), object);
      _reader->start();
      return true;
    });
    _then([this] { return _reader->last_event != 0; });
    _then([&object, this, last_event] {
      CHECK(_reader->last_event == last_event);
      CHECK(_reader->n_read == (last_event == VC_EVENT_READ_COMPLETE ? object.size : 0));
      CHECK(_engine.held == 0);
      return true;
    });
  }

  /// Change an alternate of @c _html.
  void
  _update(int index, bool is_removed)
  {
    _then([=, this] {
      CacheAlternateVector alternates;
      _engine.get_alternates(_html.key.hash, alternates);
      _html.update(*alternates.get(index), is_removed);
      return true;
    });
    _then([this] { return _html.is_done(); });
  }

  int
  _count_alternates()
  {
    CacheAlternateVector alternates;
    _engine.get_alternates(_html.key.hash, alternates);
    return alternates.count();
  }

  /// Alternates that are added, changed, lost and removed leave the other as it was.
  void
  _add_alternates(Answers answers)
  {
    static int rewrite_max_size;
    _then([=, this] {
      _reset(answers);
      rewrite_max_size = std::exchange(cache_config_alt_rewrite_max_size, 0); // So the first body stays where it is.
      _n_published     = _engine.n_published();
      return true;
    });
    _write(_html);
    _then([this] {
      CHECK(_engine.n_published() == _n_published + 1);
      _html_ref = _engine.published(_html.key.hash);
      return true;
    });
    _write(_image);
    _then([this] {
      CHECK(_engine.writer_reads == 2);
      REQUIRE(_count_alternates() == 2);
      CacheAlternateVector alternates;
      _engine.get_alternates(_html.key.hash, alternates);
      CHECK(_engine.published(_html.key.hash) != _html_ref);
      CHECK(_engine.published(alternates.get(0)->object_key()) == _html_ref);
      _image_key = alternates.get(1)->object_key();
      return true;
    });
    _read(_html, VC_EVENT_READ_COMPLETE);
    _read(_image, VC_EVENT_READ_COMPLETE);
    _then([this] {
      CHECK(_engine.writer_reads == 2);
      return true;
    });

    _update(0, !IS_REMOVED);
    _then([this] {
      CHECK(_count_alternates() == 2);
      return true;
    });
    _read(_html, VC_EVENT_READ_COMPLETE);
    _read(_image, VC_EVENT_READ_COMPLETE);

    _then([this] { return _engine.lose(_image_key), true; });
    _read(_image, CACHE_EVENT_OPEN_READ_FAILED);
    _then([this] {
      CHECK(_engine.replaced == 1);
      CHECK(_count_alternates() == 1);
      return true;
    });
    _read(_html, VC_EVENT_READ_COMPLETE);

    _update(0, IS_REMOVED);
    _then([this] {
      CHECK(!_engine.published(_html.key.hash));
      cache_config_alt_rewrite_max_size = rewrite_max_size;
      return true;
    });
    _read(_html, CACHE_EVENT_OPEN_READ_FAILED);
  }

  void
  _add_remove(Answers answers)
  {
    for (int event : {CACHE_EVENT_REMOVE, CACHE_EVENT_REMOVE_FAILED}) {
      if (event == CACHE_EVENT_REMOVE) {
        _then([=, this] { return _reset(answers), true; });
        _write(_html);
      }
      _then([this] {
        _remover = std::make_unique<Remover>(this->mutex.get());
        cacheProcessor.remove(_remover.get(), &_html.key);
        return true;
      });
      _then([this] { return _remover->last_event != 0; });
      _then([=, this] {
        CHECK(_remover->last_event == event);
        CHECK(!_engine.published(_html.key.hash));
        CHECK(!_html.stripe()->open_dir.may_be_open(_html.key.hash));
        return true;
      });
    }
  }

  /// A write that fails is not found, and neither is the start of its body.
  void
  _add_failing_store(Answers answers, int which)
  {
    _then([=, this] {
      _reset(answers);
      _engine.failing_store = which;
      _n_published          = _engine.n_published();
      _image.write();
      return true;
    });
    _then([this] { return _image.is_done(); });
    _then([this] {
      CHECK(_image.last_event == VC_EVENT_ERROR);
      CHECK(_engine.failing_store == 0);
      CHECK(_engine.n_published() == _n_published);
      return true;
    });
  }

  /// A reader gets what is stored while the writer is not done.
  void
  _add_read_while_writer(Answers answers)
  {
    static int is_enabled;
    _then([=, this] {
      _reset(answers);
      _engine.publishes.clear();
      is_enabled   = std::exchange(cache_config_read_while_writer, 1);
      _image.limit = LARGE / 2;
      _image.write();
      return true;
    });
    _then([this] { return !_engine.publishes.empty(); });
    _then([this] {
      _reader = std::make_unique<Reader>(this->mutex.get(), _image);
      _reader->start();
      return true;
    });
    _then([this] { return _reader->n_read > 0; });
    _then([this] {
      CHECK(_reader->found_writer);
      CHECK(_reader->last_event == 0);
      CHECK(!_engine.published(_image.key.hash));
      _image.resume();
      return true;
    });
    _then([this] { return _reader->last_event != 0 && _image.is_done(); });
    _then([this] {
      CHECK(_reader->last_event == VC_EVENT_READ_COMPLETE);
      CHECK(_reader->n_read == LARGE);
      CHECK(_engine.held == 0);
      cache_config_read_while_writer = is_enabled;
      _remover                       = std::make_unique<Remover>(this->mutex.get());
      cacheProcessor.remove(_remover.get(), &_image.key);
      return true;
    });
    _then([this] { return _remover->last_event != 0; });
  }

  void
  _reset(Answers answers)
  {
    _engine.answers     = answers;
    _engine.is_expiring = false;
    _engine.missing     = CacheKey{};
    _engine.kept = _engine.removed = _engine.cancelled = _engine.replaced = _engine.writer_reads = 0;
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
  Object                            _html{"http://engine.example.com/two", SMALL};
  Object                            _image{"http://engine.example.com/two", LARGE, "image/jpeg"};
  FragmentRef                       _html_ref; ///< The head when only @c _html was written.
  CacheKey                          _image_key;
  size_t                            _n_published = 0;
  std::unique_ptr<Reader>           _reader;
  std::unique_ptr<Remover>          _remover;
  std::unique_ptr<Writer>           _writer;
  std::deque<std::function<bool()>> _steps;
  int                               _polls  = 0;
  int64_t                           _active = 0; ///< How many reads there were.
};
} // namespace

TEST_CASE("Objects are written to and read from any fragment engine", "[cache][read][write]")
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new Script);
  this_thread()->execute();
}
