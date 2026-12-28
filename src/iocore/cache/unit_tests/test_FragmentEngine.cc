/** @file

  Reads objects whose fragments are stored by something other than a stripe.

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
#include "test_doubles.h"
#include "test_objects.h"
#include "../CacheShard.h"
#include "../FragmentEngine.h"
#include "../P_CacheDoc.h"
#include "../StripeSM.h"

#include "tscore/InkErrno.h"

#include <algorithm>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <utility>
#include <vector>

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int64_t  SMALL       = 2 * 1024;   ///< Is stored in the head.
constexpr uint32_t TARGET_SIZE = 300 * 1000; ///< Of the data in a fragment.
constexpr uint32_t MAX_SIZE    = 500 * 1000;
constexpr int64_t  LARGE       = 3 * 1024 * 1024; ///< Has several fragments after the head.

/** Keeps fragments in a map, and counts what it is asked to do with them.

    It has its own form and sizes of a fragment, so that nothing else can depend on those of a stripe.
 */
class ScriptedEngine : public FragmentEngine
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

  int64_t
  capacity() const override
  {
    return MAX_SIZE;
  }

  int64_t
  bytes_used() const override
  {
    return 0;
  }

  bool
  has_failed() const override
  {
    return false;
  }

  void
  close() override
  {
  }

  FragmentSizes
  sizes() const override
  {
    return {.target = TARGET_SIZE, .max = MAX_SIZE};
  }

  bool
  store(FragmentWrite &write) override
  {
    CHECK(write.data_size <= MAX_SIZE);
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

  PublishStatus
  publish(CacheKey const & /* object_key ATS_UNUSED */, std::initializer_list<FragmentChange> changes) override
  {
    CHECK(!OpenDir::Lock::is_held);
    if (answers == Answers::LATER && (_is_busy = !_is_busy)) {
      ++n_busy;
      return PublishStatus::BUSY;
    }
    if (on_publish) {
      std::exchange(on_publish, nullptr)();
    }
    if (auto const &first = *changes.begin(); first.needs_old && published(first.key) != first.old) {
      ++n_refused;
      return PublishStatus::REFUSED;
    }
    for (FragmentChange const &change : changes) {
      if (change.old) {
        CHECK(published(change.key) == change.old);
      } else {
        CHECK(!published(change.key));
      }
      if (!change.ref) {
        ++removed;
        _published.erase(_id(change.key));
        continue;
      }
      CHECK(_stored.contains(change.ref.words[0]));
      _published[_id(change.key)]  = change.ref;
      replaced                    += change.needs_old;
      publishes.push_back(change.key);
    }
    return PublishStatus::DONE;
  }

  /// Put back what lose() took.
  void
  restore(CacheKey const &key, FragmentRef ref)
  {
    _published[_id(key)] = ref;
  }

  bool
  is_behind() const override
  {
    return is_overloaded;
  }

  bool
  is_locked_here() const override
  {
    return false;
  }

  void
  remove(CacheKey const &key, FragmentRef ref) override
  {
    if (published(key) == ref) {
      ++removed;
      if (!is_keeping_all) {
        _published.erase(_id(key));
      }
    }
  }

  bool
  may_have(CacheKey const &key) override
  {
    return static_cast<bool>(published(key));
  }

  bool
  next(FragmentScan &scan) override
  {
    if (answers == Answers::AT_ONCE) {
      _answer(scan);
      return true;
    }
    auto *wait   = new ScanWait(*this, scan);
    scan.pending = wait;
    scan.status  = FragmentStatus::WAITING;
    this_ethread()->schedule_imm(wait);
    return false;
  }

  void
  cancel(FragmentScan &scan) override
  {
    CHECK(!scan.pending);
    scan.status = FragmentStatus::NONE;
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

  /// Have only the first @a size bytes of the data that is found by @a key, as if that was all of it.
  void
  shorten(CacheKey const &key, uint32_t size)
  {
    Fragment &fragment = _stored.at(published(key).words[0]);
    REQUIRE(size < fragment.data_size);
    fragment.object_size = fragment.data_size = size;
  }

  /// Get the alternates in the head that is found by @a key.
  void
  get_alternates(CacheKey const &key, CacheAlternateVector &alternates) const
  {
    Fragment const &head = _stored.at(published(key).words[0]);
    REQUIRE(head.load_alternates(alternates, head.block.get()));
  }

  Answers               answers     = Answers::AT_ONCE;
  bool                  is_expiring = false;
  CacheKey              missing;                ///< Is not found, though it is there.
  std::function<void()> on_read;                ///< Is called once, before the next read is answered.
  std::function<void()> on_publish;             ///< Called once, before what comes next is published.
  std::vector<CacheKey> publishes;              ///< The keys that something was published by, in order.
  int                   failing_store  = 0;     ///< Which store fails, counted from 1.
  bool                  is_keeping_all = false; ///< Whether what is removed is still found.
  bool                  is_overloaded  = false; ///< Whether it is to say that it is behind.
  int                   replaced       = 0;
  int                   writer_reads   = 0; ///< That are not for a client.
  int                   held           = 0;
  int                   kept           = 0;
  int                   removed        = 0;
  int                   cancelled      = 0;
  int                   n_busy         = 0; ///< How often publish() had to be asked again.
  int                   n_refused      = 0;

private:
  using Id = std::pair<uint64_t, uint64_t>;

  struct Wait : public Continuation {
    Wait(ScriptedEngine &engine, FragmentRead &read) : Continuation(read.reader->mutex.get()), _engine(engine), _read(read)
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
    ScriptedEngine &_engine;
    FragmentRead   &_read;
  };

  struct WriteWait : public Continuation {
    WriteWait(ScriptedEngine &engine, FragmentWrite &write)
      : Continuation(write.writer->mutex.get()), _engine(engine), _write(write)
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
    ScriptedEngine &_engine;
    FragmentWrite  &_write;
  };

  struct ScanWait : public Continuation {
    ScanWait(ScriptedEngine &engine, FragmentScan &scan) : Continuation(scan.reader->mutex.get()), _engine(engine), _scan(scan)
    {
      SET_HANDLER(&ScanWait::done);
    }

    int
    done(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
    {
      Continuation *reader = _scan.reader;
      _scan.pending        = nullptr;
      _engine._answer(_scan);
      delete this;
      return reader->handleEvent(FRAGMENT_EVENT_READ, nullptr);
    }

  private:
    ScriptedEngine &_engine;
    FragmentScan   &_scan;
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
    read.found       = _stored.at(ref.words[0]);
    read.ref         = ref;
    read.is_expiring = is_expiring;
    if (read.kind == FragmentKind::EARLIEST) {
      ++held;
    }
  }

  /// The heads are gone through in the order of their keys.
  void
  _answer(FragmentScan &scan)
  {
    auto spot = scan.ref ? _published.upper_bound(_id(scan.key)) : _published.begin();
    for (; spot != _published.end(); ++spot) {
      Fragment const &fragment = _stored.at(spot->second.words[0]);
      if (fragment.header_size && _id(fragment.object_key) == spot->first) {
        scan.status = FragmentStatus::FOUND;
        scan.key    = fragment.object_key;
        scan.ref    = spot->second;
        scan.found  = fragment;
        return;
      }
    }
    scan.status = FragmentStatus::ABSENT;
    scan.ref    = {};
  }

  void
  _answer(FragmentWrite &write)
  {
    if (failing_store && --failing_store == 0) {
      write.status = StoreStatus::FAILED;
      return;
    }
    // Unlike in a stripe, the data goes first.
    Fragment fragment;
    fragment.object_key    = write.object_key;
    fragment.key           = write.key;
    fragment.type          = write.type;
    fragment.object_size   = write.object_size;
    fragment.data_offset   = 8;
    fragment.data_size     = write.data_size;
    fragment.header_offset = fragment.data_offset + INK_ALIGN(write.data_size, 8);
    fragment.header_size   = write.header_size;

    int64_t const size = static_cast<int64_t>(fragment.header_offset) + fragment.header_size;
    fragment.block     = new_IOBufferData(iobuffer_size_to_index(size, MAX_BUFFER_SIZE_INDEX), MEMALIGNED);
    write.copy_data(fragment.data());
    write.copy_header(fragment.header());
    REQUIRE((!fragment.header_size || fragment.decode_alternates(CACHE_DB_VERSION)));
    write.ref = {
      {_stored.size() + 1, 0}
    };
    write.status                = StoreStatus::STORED;
    _stored[write.ref.words[0]] = fragment;
  }

  bool                         _is_busy = false; ///< Whether it said so last.
  std::map<uint64_t, Fragment> _stored;
  std::map<Id, FragmentRef>    _published;
};

constexpr int  NONE         = -1; ///< No fragment is missing.
constexpr int  HEAD         = 0;
constexpr int  EARLIEST     = 1;
constexpr int  LATER_ONE    = 2;
constexpr bool IS_EXPIRING  = true;
constexpr bool NOT_EXPIRING = false;
constexpr bool IS_REMOVED   = true;

using Answers = ScriptedEngine::Answers;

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

/// Counts the alternates that a scan offers.
class ScanCounter : public Continuation
{
public:
  explicit ScanCounter(ProxyMutex *mutex) : Continuation(mutex) { SET_HANDLER(&ScanCounter::handle); }

  int
  handle(int event, void *data)
  {
    switch (event) {
    case CACHE_EVENT_SCAN:
      vc = static_cast<CacheVConnection *>(data);
      break;
    case CACHE_EVENT_SCAN_OBJECT:
      ++n_offered;
      if (on_offer) {
        return std::exchange(on_offer, nullptr)(*static_cast<HTTPInfo *>(data));
      }
      break;
    case CACHE_EVENT_SCAN_OPERATION_FAILED:
      ++n_failed;
      break;
    default:
      last_event = event;
    }
    return CACHE_SCAN_RESULT_CONTINUE;
  }

  CacheVConnection              *vc = nullptr;
  std::function<int(HTTPInfo &)> on_offer; ///< Is asked what to do with the first alternate.

  int n_offered  = 0;
  int n_failed   = 0;
  int last_event = 0;
};

class Script : public ScriptBase
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    for (int i = 0; i < gnstripes; ++i) {
      gstripes[i]->shard.fragments = &_engine;
    }
    // Only the engine of the stripes needs their locks.
    _then([this] {
      for (int i = 0; i < gnstripes; ++i) {
        _busy.push_back(std::make_unique<StripeLockHolder>(gstripes[i]->mutex.get()));
        REQUIRE(_busy.back()->held());
      }
      return true;
    });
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
      _add_scan(answers);
      _add_scan_of_replaced(answers);
      _add_alternates(answers);
      _add_remove(answers);
      _add_remove_while_publishing(answers);
      _add_read_past_end(answers);
      _add_failing_store(answers, 1);
      _add_failing_store(answers, 2);
      _add_read_while_writer(answers);
    }
    _then([this] {
      CHECK(_engine.n_busy > 0);
      _busy.clear();
      // Nothing went to the stripes.
      for (int i = 0; i < gnstripes; ++i) {
        SCOPED_MUTEX_LOCK(lock, gstripes[i]->mutex, this_ethread());
        CHECK(gstripes[i]->directory.entries_used() == 0);
        CHECK(gstripes[i]->get_agg_buf_pos() == 0);
      }
      return true;
    });

    _then([] {
      for (int i = 0; i < gnstripes; ++i) {
        gstripes[i]->shard.fragments = &gstripes[i]->stripe_engine;
      }
      return true;
    });
    this->_run();
    return 0;
  }

private:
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
        CHECK(!_html.stripe()->shard.open_dir.may_be_open(_html.key.hash));
        return true;
      });
    }
  }

  /// A remove that comes when a writer is already publishing its head removes that head.
  void
  _add_remove_while_publishing(Answers answers)
  {
    _then([=, this] {
      _reset(answers);
      _remover           = std::make_unique<Remover>(this->mutex.get());
      _engine.on_publish = [this] { cacheProcessor.remove(_remover.get(), &_small.key); };
      _engine.lose(_small.key.hash);
      return true;
    });
    _write(_small);
    _then([this] { return _remover->last_event != 0; });
    _then([this] {
      CHECK(_remover->last_event == CACHE_EVENT_REMOVE);
      CHECK(!_engine.published(_small.key.hash));
      CHECK(!_small.stripe()->shard.open_dir.may_be_open(_small.key.hash));
      return true;
    });
    // What comes after this uses it.
    _write(_small);
  }

  /// A read from past the end of a body that is shorter than its alternate says fails, and removes that.
  void
  _add_read_past_end(Answers answers)
  {
    _then([=, this] {
      _reset(answers);
      _engine.shorten(_small.key.hash, SMALL / 2);
      _reader         = std::make_unique<Reader>(this->mutex.get(), _small);
      _reader->offset = SMALL / 2 + 1;
      _reader->start();
      return true;
    });
    _then([this] { return _reader->last_event != 0; });
    _then([this] {
      CHECK(_reader->last_event == VC_EVENT_ERROR);
      CHECK(!_engine.published(_small.key.hash));
      return true;
    });
    // What comes after this uses it.
    _write(_small);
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

  /// A scan gets what is stored, and leaves out an alternate whose body is lost.
  void
  _add_scan(Answers answers)
  {
    for (bool is_lost : {false, true}) {
      _then([=, this] {
        _reset(answers);
        if (is_lost) {
          _lost = _engine.published(_large.fragments[EARLIEST]);
          _engine.lose(_large.fragments[EARLIEST]);
        }
        _scanner = std::make_unique<ScanCounter>(this->mutex.get());
        cacheProcessor.scan(_scanner.get(), std::string_view{}, 1024 * 1024 * 1024);
        return true;
      });
      _then([this] { return _scanner->last_event != 0; });
      _then([=, this] {
        CAPTURE(is_lost);
        CHECK(_scanner->last_event == CACHE_EVENT_SCAN_DONE);
        // Each stripe has the same engine here.
        CHECK(_scanner->n_offered == (is_lost ? 1 : 2) * gnstripes);
        if (is_lost) {
          _engine.restore(_large.fragments[EARLIEST], _lost);
        }
        return true;
      });
    }
  }

  /// A head that was replaced since the scan came to it is not overwritten.
  void
  _add_scan_of_replaced(Answers answers)
  {
    _then([=, this] {
      _reset(answers);
      _scanner           = std::make_unique<ScanCounter>(this->mutex.get());
      _scanner->on_offer = [this](HTTPInfo &info) {
        _scanned = generate_key(info).hash;
        _lost    = _engine.published(_scanned);
        _engine.lose(_scanned);
        _engine.publishes.clear();
        HTTPInfo changed; // The cache takes this over.
        changed.copy(&info);
        cache_set_http_info(_scanner->vc, &changed);
        return CACHE_SCAN_RESULT_UPDATE;
      };
      cacheProcessor.scan(_scanner.get(), std::string_view{}, 1024 * 1024 * 1024);
      return true;
    });
    _then([this] { return _scanner->last_event != 0; });
    _then([this] {
      CHECK(_scanner->last_event == CACHE_EVENT_SCAN_DONE);
      CHECK(_scanner->n_failed == 1);
      CHECK(_engine.n_refused == 1);
      CHECK(_engine.publishes.empty());
      CHECK(!_engine.published(_scanned));
      _engine.restore(_scanned, _lost);
      return true;
    });
  }

  void
  _reset(Answers answers)
  {
    _engine.answers     = answers;
    _engine.is_expiring = false;
    _engine.missing     = CacheKey{};
    _engine.kept = _engine.removed = _engine.cancelled = _engine.replaced = _engine.writer_reads = _engine.n_refused = 0;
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

  std::vector<std::unique_ptr<StripeLockHolder>> _busy;
  ScriptedEngine                                 _engine;
  Object                                         _small{"http://engine.example.com/small", SMALL};
  Object                                         _large{"http://engine.example.com/large", LARGE};
  Object                                         _html{"http://engine.example.com/two", SMALL};
  Object                                         _image{"http://engine.example.com/two", LARGE, "image/jpeg"};
  FragmentRef                                    _html_ref; ///< The head when only @c _html was written.
  CacheKey                                       _image_key;
  size_t                                         _n_published = 0;
  std::unique_ptr<Reader>                        _reader;
  std::unique_ptr<Remover>                       _remover;
  std::unique_ptr<ScanCounter>                   _scanner;
  FragmentRef                                    _lost; ///< What a test took out, to be put back.
  CacheKey                                       _scanned;
  std::unique_ptr<Writer>                        _writer;
  int64_t                                        _active = 0; ///< How many reads there were.
};
} // namespace

TEST_CASE("Objects are written to and read from any fragment engine", "[cache][read][write]")
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new Script);
  this_thread()->execute();
}

namespace
{
constexpr bool IS_BEHIND  = true;
constexpr bool KEEPS_UP   = false;
constexpr bool HAS_WRITER = true;
constexpr bool IS_UNUSED  = false;
constexpr int  ACCEPTED   = 0;

enum class Opens {
  ALONE, ///< It is to be the only writer.
  WITH_OTHERS,
  FOR_UPDATE,
  FOR_REMOVAL,
};

struct OpenCase {
  char const *description; ///< What the case exercises.
  Opens       how;
  bool        is_behind;  ///< Whether the engine has too much to store already.
  bool        has_writer; ///< Whether the object has another.
  int         result;     ///< What the writer is told.
};

constexpr OpenCase OPEN_CASES[] = {
  {"new object",                         Opens::ALONE,       KEEPS_UP,  IS_UNUSED,  ACCEPTED         },
  {"object that is being written",       Opens::ALONE,       KEEPS_UP,  HAS_WRITER, ECACHE_DOC_BUSY  },
  {"another alternate at the same time", Opens::WITH_OTHERS, KEEPS_UP,  HAS_WRITER, ACCEPTED         },
  {"engine that is behind",              Opens::ALONE,       IS_BEHIND, IS_UNUSED,  ECACHE_WRITE_FAIL},
  {"update of the headers",              Opens::FOR_UPDATE,  IS_BEHIND, IS_UNUSED,  ACCEPTED         },
  {"removal, which stores nothing",      Opens::FOR_REMOVAL, IS_BEHIND, IS_UNUSED,  ACCEPTED         },
};
} // end anonymous namespace

TEST_CASE("Objects are opened for writing where there is no stripe", "[cache][write]")
{
  constexpr int   VOLUME = 5;
  constexpr char  PATH[] = "/not/a/disk";
  OpenCase const &test   = GENERATE_REF(from_range(OPEN_CASES));
  CAPTURE(test.description);

  CacheVol vol;
  vol.vol_number = VOLUME;
  for (CacheStatsBlock *rsb : {&cache_rsb, &vol.vol_rsb}) {
    rsb->write_backlog_failure = ts::Metrics::Counter::createPtr("unit_test.shard.write_backlog_failure");
  }
  ScriptedEngine engine;
  engine.is_overloaded = test.is_behind;
  CacheShard shard{PATH, -1};
  shard.fragments = &engine;
  shard.cache_vol = &vol;

  // The rest of it needs a cache, so these are only opened and closed.
  CacheKey key;
  rand_CacheKey(&key);
  FakeVC other, vc;
  for (FakeVC *writer : {&other, &vc}) {
    writer->mutex     = new_ProxyMutex();
    writer->shard     = &shard;
    writer->first_key = key;
  }
  SCOPED_MUTEX_LOCK(other_lock, other.mutex, this_ethread());
  SCOPED_MUTEX_LOCK(lock, vc.mutex, this_ethread());
  vc.f.update = test.how == Opens::FOR_UPDATE;
  vc.f.remove = test.how == Opens::FOR_REMOVAL;
  if (test.has_writer) {
    REQUIRE(shard.open_write_lock(&other, true, 2) == ACCEPTED);
  }

  CHECK(shard.open_write_lock(&vc, test.how == Opens::WITH_OTHERS, 2) == test.result);
  CHECK((vc.od != nullptr) == (test.result == ACCEPTED));
  CHECK(vc.get_volume_number() == VOLUME);
  CHECK(vc.get_disk_path() == std::string_view{PATH});

  for (FakeVC *writer : {&other, &vc}) {
    if (writer->od) {
      shard.close_write(writer);
    }
  }
  CHECK(!shard.open_dir.may_be_open(vc.first_key));
}

TEST_CASE("A scan goes to each part of a volume once", "[cache][scan]")
{
  constexpr int                          N_STRIPES = 3;
  CacheDisk                              disk;
  std::vector<std::unique_ptr<StripeSM>> stripes;
  CacheHostRecord                        record;
  CHECK(record.next_shard(nullptr) == nullptr);

  init_disk(disk);
  record.shards = static_cast<CacheShard **>(ats_malloc(N_STRIPES * sizeof(CacheShard *)));
  for (int i = 0; i < N_STRIPES; ++i) {
    stripes.push_back(std::make_unique<StripeSM>(&disk, 12800, 0));
    record.shards[record.num_vols++] = &stripes.back()->shard;
  }

  CacheShard *shard = nullptr;
  for (auto const &stripe : stripes) {
    shard = record.next_shard(shard);
    CHECK(shard == &stripe->shard);
  }
  CHECK(record.next_shard(shard) == nullptr);

  // The volumes can have changed since the last one.
  CacheShard const gone{nullptr, -1};
  CHECK(record.next_shard(&gone) == nullptr);
}
