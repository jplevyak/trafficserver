/** @file

  Scans of all that is stored, and the changes that they make.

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
#include "test_objects.h"

#include <functional>
#include <list>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int64_t SMALL  = 2 * 1024;         ///< Is stored in the head.
constexpr int64_t LARGE  = 3 * 1024 * 1024;  ///< Has several fragments after the head.
constexpr int64_t FILLER = 10 * 1024 * 1024; ///< Pushes what was written before it to disk, which is all that a scan looks at.

constexpr int    N_BULKY   = 240;
constexpr int    BATCH     = 20;
constexpr int    PADS      = 4;
constexpr size_t PAD_SIZE  = 15 * 1000;          ///< With this, some heads reach over the end of what a scan reads at once.
constexpr int    SCAN_RATE = 1024 * 1024 * 1024; ///< KB per second, so high that the scan never waits.
constexpr std::pair<int64_t, int64_t> NOT_ACTIVE{0, 0};
constexpr std::pair<int64_t, int64_t> ONE_ACTIVE{1, 1};

constexpr char HTML[]      = "text/html;charset=utf-8";
constexpr char IMAGE[]     = "image/jpeg";
constexpr char SERVER[]    = "scan-test";
constexpr char BULKY_URL[] = "http://bulky.example.com/";

/// Scans the cache, and counts what it is offered.
class Scanner : public Continuation
{
public:
  using Decide = std::function<int(std::string const &name, HTTPInfo &info)>;

  Scanner(ProxyMutex *mutex, Decide decide) : Continuation(mutex), _decide(std::move(decide)) { SET_HANDLER(&Scanner::handle); }

  void
  start()
  {
    action = cacheProcessor.scan(this, std::string_view{}, SCAN_RATE);
  }

  int
  handle(int event, void *data)
  {
    REQUIRE(last_event == 0);
    switch (event) {
    case CACHE_EVENT_SCAN:
      vc = static_cast<CacheVConnection *>(data);
      return CACHE_SCAN_RESULT_CONTINUE;
    case CACHE_EVENT_SCAN_OBJECT: {
      HTTPInfo         &info = *static_cast<HTTPInfo *>(data);
      std::string const name = name_of(info);
      ++offered[name];
      return _decide ? _decide(name, info) : CACHE_SCAN_RESULT_CONTINUE;
    }
    case CACHE_EVENT_SCAN_OPERATION_BLOCKED:
      ++n_blocked;
      return CACHE_SCAN_RESULT_CONTINUE;
    case CACHE_EVENT_SCAN_OPERATION_FAILED:
      ++n_failed;
      return CACHE_SCAN_RESULT_CONTINUE;
    default:
      last_event = event;
      result     = data;
      return EVENT_DONE;
    }
  }

  static std::string
  name_of(HTTPInfo &info)
  {
    URL const *url = info.request_get()->url_get();
    return std::string{url->host_get()} + "/" + std::string{url->path_get()} + " " +
           std::string{info.response_get()->value_get(static_cast<std::string_view>(MIME_FIELD_CONTENT_TYPE))};
  }

  std::map<std::string, int> offered; ///< How often, by name_of().
  Action                    *action     = nullptr;
  CacheVConnection          *vc         = nullptr;
  void                      *result     = nullptr;
  int                        last_event = 0;
  int                        n_blocked  = 0;
  int                        n_failed   = 0;

private:
  Decide _decide;
};

class Script : public ScriptBase
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    _add_scan("nothing", nullptr, [] {});
    _add_objects();
    _add_scan("everything", nullptr, [this] { _check_offered_once(); });
    _add_changes();
    _add_cancel();
    _add_blocked();
    _run();
    return EVENT_DONE;
  }

private:
  /// How many scans there are, for the cache and for the volume that has the objects.
  std::pair<int64_t, int64_t>
  _n_active() const
  {
    int const type = static_cast<int>(CacheOpType::Scan);
    return {ts::Metrics::Gauge::load(cache_rsb.status[type].active),
            ts::Metrics::Gauge::load(_kept.stripe()->cache_vol->vol_rsb.status[type].active)};
  }

  void
  _write(Object &object, bool is_concurrent = false)
  {
    _then([&object, is_concurrent] { return object.write(CacheAlternateWrite::add(is_concurrent)), true; });
    _then([&object] { return object.is_done(); });
    _then([&object] {
      REQUIRE(object.last_event == VC_EVENT_WRITE_COMPLETE);
      return true;
    });
  }

  void
  _read(Object &object, int last_event)
  {
    _then([&object, this] {
      _reader = std::make_unique<Reader>(this->mutex.get(), object);
      _reader->start();
      return true;
    });
    _then([this] { return _reader->last_event != 0; });
    _then([&object, last_event, this] {
      CAPTURE(object.url);
      CHECK(_reader->last_event == last_event);
      return true;
    });
  }

  void
  _add_scan(char const *description, Scanner::Decide decide, std::function<void()> check)
  {
    _then([decide, this] {
      _scanner = std::make_unique<Scanner>(this->mutex.get(), decide);
      _scanner->start();
      return true;
    });
    _then([this] { return _scanner->last_event != 0; });
    _then([description, check, this] {
      CAPTURE(description);
      CHECK(_scanner->last_event == CACHE_EVENT_SCAN_DONE);
      CHECK(_scanner->result == nullptr);
      CHECK(_n_active() == NOT_ACTIVE);
      check();
      return true;
    });
  }

  void
  _add_objects()
  {
    for (int i = 0; i < N_BULKY; ++i) {
      Object &object = _bulky.emplace_back((BULKY_URL + std::to_string(i)).c_str(), SMALL);
      for (int pad = 0; pad < PADS; ++pad) {
        object.info.response_get()->value_set("X-Pad-" + std::to_string(pad), std::string(PAD_SIZE, 'x'));
      }
    }
    for (int first = 0; first < N_BULKY; first += BATCH) {
      _then([first, this] {
        for (int i = first; i < first + BATCH; ++i) {
          _nth(i).write();
        }
        return true;
      });
      _then([first, this] {
        for (int i = first; i < first + BATCH; ++i) {
          if (!_nth(i).is_done()) {
            return false;
          }
        }
        return true;
      });
    }
    for (Object *object : {&_single, &_large, &_html, &_image, &_kept, &_other, &_changed, &_busy}) {
      _write(*object);
    }
    _write(_filler);
  }

  Object &
  _nth(int i)
  {
    return *std::next(_bulky.begin(), i);
  }

  int
  _times_offered(Object &object) const
  {
    auto const spot = _scanner->offered.find(Scanner::name_of(object.info));
    return spot == _scanner->offered.end() ? 0 : spot->second;
  }

  void
  _check_bulky()
  {
    int n_right = 0;
    for (Object &object : _bulky) {
      n_right += _times_offered(object) == 1;
    }
    CHECK(n_right == N_BULKY);
  }

  void
  _check_offered_once()
  {
    _check_bulky();
    for (Object *object : {&_single, &_large, &_html, &_image, &_kept, &_other, &_changed, &_busy}) {
      CAPTURE(object->url);
      CHECK(_times_offered(*object) == 1);
    }
    CHECK(_scanner->n_failed == 0);
    CHECK(_scanner->n_blocked == 0);
  }

  /// Objects and alternates are removed and changed, and the rest stay as they were.
  void
  _add_changes()
  {
    _add_scan(
      "changes",
      [this](std::string const &name, HTTPInfo &info) {
        CHECK(_n_active() == ONE_ACTIVE);
        if (name == Scanner::name_of(_single.info) || name == Scanner::name_of(_large.info)) {
          return CACHE_SCAN_RESULT_DELETE;
        }
        if (name == Scanner::name_of(_html.info)) {
          return CACHE_SCAN_RESULT_DELETE_ALL_ALTERNATES;
        }
        if (name == Scanner::name_of(_other.info)) {
          return CACHE_SCAN_RESULT_DELETE;
        }
        if (name == Scanner::name_of(_changed.info)) {
          HTTPInfo changed; // The cache takes this over.
          changed.copy(&info);
          changed.response_get()->value_set(static_cast<std::string_view>(MIME_FIELD_SERVER), SERVER);
          cache_set_http_info(_scanner->vc, &changed);
          return CACHE_SCAN_RESULT_UPDATE;
        }
        return CACHE_SCAN_RESULT_CONTINUE;
      },
      [this] {
        _check_bulky();
        CHECK(_times_offered(_single) == 1);
        CHECK(_times_offered(_large) == 1);
        CHECK(_times_offered(_html) == 1);
        CHECK(_times_offered(_image) == 0);
        CHECK(_times_offered(_kept) == 1);
        CHECK(_times_offered(_other) == 1);
        CHECK(_times_offered(_changed) == 1);
        CHECK(_scanner->n_failed == 0);
        CHECK(_scanner->n_blocked == 0);
      });
    for (Object *object : {&_single, &_large, &_html, &_image, &_other}) {
      _read(*object, CACHE_EVENT_OPEN_READ_FAILED);
    }
    for (Object *object : {&_kept, &_changed, &_busy, &_nth(0), &_nth(N_BULKY - 1)}) {
      _read(*object, VC_EVENT_READ_COMPLETE);
    }
    _write(_filler2);
    _add_scan(
      "what was changed",
      [this](std::string const &name, HTTPInfo &info) {
        if (name == Scanner::name_of(_changed.info)) {
          CHECK(info.response_get()->value_get(static_cast<std::string_view>(MIME_FIELD_SERVER)) == SERVER);
          CHECK(info.object_size_get() == SMALL);
        }
        return CACHE_SCAN_RESULT_CONTINUE;
      },
      [this] {
        for (Object *object : {&_single, &_large, &_html, &_image, &_other}) {
          CAPTURE(object->url);
          CHECK(_times_offered(*object) == 0);
        }
        for (Object *object : {&_kept, &_changed, &_busy, &_nth(0)}) {
          CAPTURE(object->url);
          CHECK(_times_offered(*object) == 1);
        }
      });
  }

  /// Nothing more is offered to one that gives up, whether it says so or cancels.
  void
  _add_cancel()
  {
    static constexpr int N_WANTED = 3;
    for (bool is_cancelled : {true, false}) {
      _then([=, this] {
        _n_offered = 0;
        _scanner   = std::make_unique<Scanner>(this->mutex.get(), [=, this](std::string const &, HTTPInfo &) {
          if (++_n_offered < N_WANTED) {
            return CACHE_SCAN_RESULT_CONTINUE;
          }
          if (is_cancelled) {
            _scanner->action->cancel();
            return CACHE_SCAN_RESULT_CONTINUE;
          }
          return CACHE_SCAN_RESULT_DONE;
        });
        _scanner->start();
        return true;
      });
      _then([this] { return _n_offered >= N_WANTED && _polls > 10; });
      _then([this] {
        CHECK(_n_offered == N_WANTED);
        CHECK(_scanner->last_event == 0);
        CHECK(_n_active() == NOT_ACTIVE);
        return true;
      });
    }
  }

  /// An object that is being written is left as it is, and the scan goes on after it.
  void
  _add_blocked()
  {
    _then([this] {
      _writer = std::make_unique<Writer>(this->mutex.get());
      cacheProcessor.open_write(_writer.get(), &_busy.key, CacheAlternateWrite::add(true));
      return true;
    });
    _then([this] { return _writer->vc != nullptr; });
    _add_scan(
      "one being written",
      [this](std::string const &name, HTTPInfo &info) {
        if (name != Scanner::name_of(_busy.info)) {
          return CACHE_SCAN_RESULT_CONTINUE;
        }
        HTTPInfo changed;
        changed.copy(&info);
        cache_set_http_info(_scanner->vc, &changed);
        return CACHE_SCAN_RESULT_UPDATE;
      },
      [this] {
        CHECK(_scanner->n_blocked == 1);
        CHECK(_times_offered(_busy) == 1);
        CHECK(_times_offered(_kept) == 1);
        _writer->vc->do_io_close(EINVAL);
      });
    _read(_busy, VC_EVENT_READ_COMPLETE);
  }

  std::list<Object> _bulky;
  Object            _single{"http://scan.example.com/single", SMALL, HTML};
  Object            _large{"http://scan.example.com/large", LARGE, HTML};
  Object            _html{"http://scan.example.com/both", SMALL, HTML};
  Object            _image{"http://scan.example.com/both", LARGE, IMAGE};
  Object            _kept{"http://scan.example.com/one", SMALL, HTML};
  Object            _other{"http://scan.example.com/one", LARGE, IMAGE};
  Object            _changed{"http://scan.example.com/changed", SMALL, HTML};
  Object            _busy{"http://scan.example.com/busy", SMALL, HTML};
  Object            _filler{"http://filler.example.com/1", FILLER, HTML};
  Object            _filler2{"http://filler.example.com/2", FILLER, HTML};

  std::unique_ptr<Scanner> _scanner;
  std::unique_ptr<Reader>  _reader;
  std::unique_ptr<Writer>  _writer;
  int                      _n_offered = 0;
};
} // namespace

TEST_CASE("A scan offers each alternate once, and changes only what it is told to", "[cache][scan]")
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new Script);
  this_ethread()->execute();
}
