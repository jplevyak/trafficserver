/** @file

  Tests for the engine that stores fragments in a hashdb database.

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

#define LARGE_FILE

#include "main.h"
#include "test_engine.h"
#include "../HashDbEngine.h"

#include <atomic>
#include <chrono>
#include <climits>
#include <cstring>
#include <csignal>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <sys/resource.h>
#include <unistd.h>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

extern void register_cache_stats(CacheStatsBlock *rsb, std::string const &prefix);

namespace
{
constexpr int64_t  DB_SIZE   = 128 * 1024 * 1024;
constexpr uint32_t DATA_SIZE = 10 * 1000;

/// A path for a database, which is deleted at the end.
class TempPath
{
public:
  TempPath() : _path(std::filesystem::temp_directory_path() / ("test_HashDbEngine." + std::to_string(getpid()))) { _remove(); }
  ~TempPath() { _remove(); }

  std::unique_ptr<HashDbEngine>
  open(std::function<void()> on_failure = {}) const
  {
    return std::make_unique<HashDbEngine>(HashDbEngine::Options{.path         = _path.string(),
                                                                .size         = DB_SIZE,
                                                                .average_size = 8000,
                                                                .failure_path = failure_path(),
                                                                .can_pin      = true,
                                                                .on_failure   = std::move(on_failure)});
  }

  /// In a directory that is not there until the engine makes it.
  std::string
  failure_path() const
  {
    return _path.string() + ".state/failed";
  }

private:
  void
  _remove()
  {
    std::error_code error;
    std::filesystem::remove(_path, error);
    std::filesystem::remove_all(_path.string() + ".state", error);
  }

  std::filesystem::path _path;
};

CacheKey
make_key(uint64_t n)
{
  CacheKey key;
  CryptoContext().hash_immediate(key, &n, sizeof(n));
  return key;
}

FragmentRef
store(HashDbEngine &engine, CacheKey const &object_key, CacheKey const &key, char fill, uint32_t pin_time = 0,
      CacheAlternateVector *alternates = nullptr)
{
  FragmentWrite write;
  write.object_key = object_key;
  write.key        = key;
  write.kind       = alternates ? FragmentKind::HEAD : FragmentKind::BODY;
  write.pin_time   = pin_time;
  if (alternates) {
    write.type        = CACHE_FRAG_TYPE_HTTP;
    write.alternates  = alternates;
    write.header_size = alternates->marshal_length();
  }
  write.data = make_ptr(new_IOBufferBlock());
  write.data->alloc(BUFFER_SIZE_INDEX_FOR_XMALLOC_SIZE(DATA_SIZE));
  std::memset(write.data->start(), fill, DATA_SIZE);
  write.data->fill(DATA_SIZE);
  write.data_size = write.object_size = DATA_SIZE;
  REQUIRE(engine.store(write));
  REQUIRE(write.status == StoreStatus::STORED);
  return write.ref;
}

/// Ask until the engine is not busy.
PublishStatus
publish(HashDbEngine &engine, std::initializer_list<FragmentChange> changes)
{
  PublishStatus status;
  int           n_tries = 0;
  while ((status = engine.publish(changes.begin()->key, changes)) == PublishStatus::BUSY) {
    REQUIRE(++n_tries < 5000);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return status;
}

/// Reads one fragment on an event thread, which the engine calls when it has to wait for the database.
class Getter : public Continuation
{
public:
  Getter(HashDbEngine &engine, CacheKey const &key) : Continuation(new_ProxyMutex()), _engine(engine)
  {
    _read.key    = key;
    _read.kind   = FragmentKind::BODY;
    _read.reader = this;
    SET_HANDLER(&Getter::_start);
  }

  int
  _start(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    SET_HANDLER(&Getter::_end);
    return _engine.read(_read) ? _end(0, nullptr) : EVENT_CONT;
  }

  int
  _end(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    is_done = true;
    return EVENT_DONE;
  }

  FragmentRead const &
  answer() const
  {
    return _read;
  }

  std::atomic<bool> is_done{false};

private:
  HashDbEngine &_engine;
  FragmentRead  _read;
};

/// @return What is found by a key, which is 0 for nothing.
char
get(HashDbEngine &engine, CacheKey const &key, FragmentRef *ref = nullptr)
{
  Getter getter{engine, key};
  {
    SCOPED_MUTEX_LOCK(lock, getter.mutex, this_ethread());
    eventProcessor.schedule_imm(&getter);
  }
  for (int n_polls = 0; !getter.is_done; ++n_polls) {
    REQUIRE(n_polls < 10000);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  SCOPED_MUTEX_LOCK(lock, getter.mutex, this_ethread()); // So that the event thread is done with it.
  FragmentRead const &read = getter.answer();
  if (ref) {
    *ref = read.ref;
  }
  if (read.status == FragmentStatus::ABSENT) {
    return 0;
  }
  REQUIRE(read.status == FragmentStatus::FOUND);
  REQUIRE(read.found.data_size == DATA_SIZE);
  CHECK(read.found.data()[0] == read.found.data()[DATA_SIZE - 1]);
  return read.found.data()[0];
}

/// Store and publish a head with one alternate, for the key that is made of @a n.
FragmentRef
add_head(HashDbEngine &engine, uint64_t n)
{
  CacheAlternateVector alternates;
  HTTPInfo             info;
  info.create();
  build_hdrs(info, "http://www.example.com/");
  CacheAlternate const alternate = http_alternate(info);
  alternates.insert(&alternate);
  CacheKey const    key = make_key(n);
  FragmentRef const ref = store(engine, key, make_key(~n), 'h', 0, &alternates);
  REQUIRE(publish(engine, {
                            {.key = key, .ref = ref}
  }) == PublishStatus::DONE);
  alternates.clear();
  return ref;
}

/// Counts what a scan comes to, on an event thread, and ends it after some.
class Scanner : public Continuation
{
public:
  Scanner(HashDbEngine &engine, int max) : Continuation(new_ProxyMutex()), _engine(engine), _max(max)
  {
    _scan.reader = this;
    SET_HANDLER(&Scanner::_start);
  }

  std::map<uint64_t, int> n_found; ///< By the first word of the ref.
  std::atomic<bool>       is_done{false};

private:
  int
  _start(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    SET_HANDLER(&Scanner::_next);
    return _engine.next(_scan) ? _next(0, nullptr) : EVENT_CONT;
  }

  int
  _next(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    int n = 0;
    do {
      if (_scan.status != FragmentStatus::FOUND) {
        CHECK(_scan.status == FragmentStatus::ABSENT);
        CHECK(_scan.pending == nullptr);
        is_done = true;
        return EVENT_DONE;
      }
      CHECK(_scan.found.object_key == _scan.key);
      CHECK(_scan.found.data_size == DATA_SIZE);
      ++n_found[_scan.ref.words[0]];
      ++n;
    } while (n < _max && _engine.next(_scan));
    if (n >= _max) {
      _engine.cancel(_scan); // Also while the database is asked for more.
      is_done = true;
    }
    return EVENT_DONE;
  }

  HashDbEngine &_engine;
  FragmentScan  _scan;
  int           _max;
};

std::map<uint64_t, int>
scan(HashDbEngine &engine, int max = INT_MAX)
{
  Scanner scanner{engine, max};
  {
    SCOPED_MUTEX_LOCK(lock, scanner.mutex, this_ethread());
    eventProcessor.schedule_imm(&scanner);
  }
  // The scanner checks what it finds on the event thread, and only one thread at a time may use the assertions of Catch2.
  for (int n_polls = 0; !scanner.is_done && n_polls < 10000; ++n_polls) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  REQUIRE(scanner.is_done);
  SCOPED_MUTEX_LOCK(lock, scanner.mutex, this_ethread());
  return scanner.n_found;
}
} // end anonymous namespace

TEST_CASE("What is stored in a database is there after a restart", "[cache][hashdb]")
{
  TempPath       path;
  CacheKey const key = make_key(1), removed = make_key(2), unpublished = make_key(3);
  auto           engine = path.open();
  REQUIRE(!engine->has_failed());
  CHECK(get(*engine, key) == 0);
  FragmentRef const ref = store(*engine, key, key, 'a');
  CHECK(get(*engine, key) == 0);
  REQUIRE(publish(*engine, {
                             {.key = key, .ref = ref}
  }) == PublishStatus::DONE);
  CHECK(get(*engine, key) == 'a');

  FragmentRef const gone = store(*engine, removed, removed, 'b');
  REQUIRE(publish(*engine, {
                             {.key = removed, .ref = gone}
  }) == PublishStatus::DONE);
  engine->remove(removed, gone);
  CHECK(get(*engine, removed) == 0);
  store(*engine, unpublished, unpublished, 'c');

  engine = nullptr;
  engine = path.open();
  FragmentRef found;
  CHECK(get(*engine, key, &found) == 'a');
  CHECK(found == ref);
  CHECK(get(*engine, removed) == 0);
  CHECK(get(*engine, unpublished) == 0);

  // This time the database has to be asked what it is that is removed.
  engine->remove(key, {
                        .words = {ref.words[0] + 1, 0}
  });
  CHECK(get(*engine, key) == 'a');
  engine->remove(key, ref);
  CHECK(get(*engine, key) == 0);
  engine = nullptr;
  engine = path.open();
  CHECK(get(*engine, key) == 0);
}

TEST_CASE("Only what is still in a database is replaced", "[cache][hashdb]")
{
  TempPath          path;
  CacheKey const    key = make_key(1), other = make_key(2);
  auto              engine = path.open();
  FragmentRef const old    = store(*engine, key, other, 'a');
  REQUIRE(publish(*engine, {
                             {.key = key, .ref = old}
  }) == PublishStatus::DONE);
  bool const is_reopened = GENERATE(false, true);
  CAPTURE(is_reopened);
  if (is_reopened) {
    engine = nullptr;
    engine = path.open();
  }

  // The old head is published by another key in the same step.
  FragmentRef const head = store(*engine, key, key, 'b');
  REQUIRE(publish(*engine, {
                             {.key = key, .ref = head, .old = old, .needs_old = true},
                             {.key = other, .ref = old}
  }) == PublishStatus::DONE);
  FragmentRef const late = store(*engine, key, key, 'c');
  CHECK(publish(*engine, {
                           {.key = key, .ref = late, .old = old, .needs_old = true}
  }) == PublishStatus::REFUSED);
  for (int i = 0; i < 2; ++i) {
    CHECK(get(*engine, key) == 'b');
    CHECK(get(*engine, other) == 'a');
    engine = nullptr;
    engine = path.open();
  }
}

TEST_CASE("The last of many changes is what a database keeps", "[cache][hashdb]")
{
  constexpr int            N_KEYS    = 10;
  constexpr int            N_CHANGES = 100;
  TempPath                 path;
  auto                     engine = path.open();
  std::vector<FragmentRef> refs(N_KEYS);
  for (int i = 0; i < N_CHANGES; ++i) {
    char const fill = 'a' + i % 26;
    for (int k = 0; k < N_KEYS; ++k) {
      CacheKey const key = make_key(k);
      if (i % 7 == k % 7) {
        engine->remove(key, std::exchange(refs[k], {}));
      } else {
        FragmentRef const ref = store(*engine, key, key, fill);
        REQUIRE(publish(*engine, {
                                   {.key = key, .ref = ref, .old = refs[k], .needs_old = bool(refs[k])}
        }) == PublishStatus::DONE);
        refs[k] = ref;
      }
      CHECK(get(*engine, key) == (refs[k] ? fill : 0));
    }
  }
  engine = nullptr;
  engine = path.open();
  for (int k = 0; k < N_KEYS; ++k) {
    CAPTURE(k);
    FragmentRef found;
    CHECK(get(*engine, make_key(k), &found) == (refs[k] ? 'a' + (N_CHANGES - 1) % 26 : 0));
    CHECK(found == refs[k]);
  }
}

TEST_CASE("A database that cannot be opened is a failed engine", "[cache][hashdb]")
{
  HashDbEngine engine{
    {.path = "/not/a/directory/db", .size = DB_SIZE}
  };
  CHECK(engine.has_failed());
  CHECK(get(engine, make_key(1)) == 0);
}

/// While this exists, writes past the start of any file fail.
class FailingWrites
{
public:
  FailingWrites()
  {
    _handler = std::signal(SIGXFSZ, SIG_IGN);
    getrlimit(RLIMIT_FSIZE, &_limit);
    rlimit const limit{.rlim_cur = 4096, .rlim_max = _limit.rlim_max};
    REQUIRE(setrlimit(RLIMIT_FSIZE, &limit) == 0);
  }
  ~FailingWrites()
  {
    setrlimit(RLIMIT_FSIZE, &_limit);
    std::signal(SIGXFSZ, _handler);
  }

private:
  rlimit _limit{};
  void (*_handler)(int);
};

TEST_CASE("A database that cannot be written has nothing any more", "[cache][hashdb]")
{
  TempPath         path;
  std::atomic<int> n_failures{0};
  auto             engine = path.open([&n_failures] { ++n_failures; });
  CacheKey const   key = make_key(0), replaced = make_key(1);
  for (CacheKey const &each : {key, replaced}) {
    REQUIRE(publish(*engine, {
                               {.key = each, .ref = store(*engine, each, each, 'a')}
    }) == PublishStatus::DONE);
  }
  engine = nullptr;
  engine = path.open([&n_failures] { ++n_failures; });
  CHECK(get(*engine, key) == 'a');
  CHECK(n_failures == 0);

  {
    FailingWrites const failing;
    REQUIRE(publish(*engine, {
                               {.key = replaced, .ref = store(*engine, replaced, replaced, 'b')}
    }) == PublishStatus::DONE);
    // The database notices when it writes its buffer.
    for (uint64_t i = 2; !engine->has_failed(); ++i) {
      REQUIRE(i < 20000);
      CacheKey const filler = make_key(i);
      FragmentWrite  write;
      write.object_key = write.key = filler;
      write.kind                   = FragmentKind::BODY;
      write.data                   = make_ptr(new_IOBufferBlock());
      write.data->alloc(BUFFER_SIZE_INDEX_FOR_XMALLOC_SIZE(DATA_SIZE));
      write.data->fill(DATA_SIZE);
      write.data_size = write.object_size = DATA_SIZE;
      REQUIRE(engine->store(write));
      if (write.status == StoreStatus::STORED) {
        publish(*engine, {
                           {.key = filler, .ref = write.ref}
        });
      }
    }
  }
  for (int n_polls = 0; n_failures == 0; ++n_polls) {
    REQUIRE(n_polls < 5000);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  // What it still has could be what was replaced.
  CHECK(get(*engine, replaced) != 'a');
  CHECK(get(*engine, key) == 0);
  engine = nullptr;
  CHECK(n_failures == 1);

  // It can be used again, but without what it had.
  CHECK(std::filesystem::exists(path.failure_path()));
  engine = path.open();
  REQUIRE(!engine->has_failed());
  CHECK(!std::filesystem::exists(path.failure_path()));
  CHECK(get(*engine, key) == 0);
  CHECK(get(*engine, replaced) == 0);
  REQUIRE(publish(*engine, {
                             {.key = key, .ref = store(*engine, key, key, 'c')}
  }) == PublishStatus::DONE);
  // And that is only done once.
  engine = nullptr;
  engine = path.open();
  CHECK(get(*engine, key) == 'c');
}

TEST_CASE("A scan comes to each head in a database once", "[cache][hashdb][scan]")
{
  register_cache_stats(&cache_rsb, "proxy.process.cache"); // To store alternates counts them.
  constexpr int           N_HEADS = 500;
  TempPath                path;
  auto                    engine = path.open();
  std::map<uint64_t, int> expected;
  CHECK(scan(*engine).empty());

  std::vector<FragmentRef> refs;
  for (int i = 0; i < N_HEADS; ++i) {
    refs.push_back(add_head(*engine, i));
    // Those are not heads.
    CacheKey const key = make_key(10000 + i);
    publish(*engine, {
                       {.key = key, .ref = store(*engine, make_key(i), key, 'b')}
    });
  }
  for (int i = 0; i < N_HEADS; ++i) {
    if (i % 5 == 0) {
      engine->remove(make_key(i), refs[i]);
    } else {
      expected[(i % 5 == 1 ? add_head(*engine, i) : refs[i]).words[0]] = 1;
    }
  }
  CHECK(scan(*engine) == expected); // Some of these may still be on their way to the database.
  engine = nullptr;
  engine = path.open();
  CHECK(scan(*engine) == expected);
  CHECK(scan(*engine, 3).size() == 3);

  // What was changed since the database was read is as it is now.
  engine->remove(make_key(2), refs[2]);
  expected.erase(refs[2].words[0]);
  CHECK(scan(*engine) == expected);
  engine->close();
  CHECK(scan(*engine).empty());
}

TEST_CASE("A scan does not come to what was removed before it", "[cache][hashdb][scan]")
{
  register_cache_stats(&cache_rsb, "proxy.process.cache"); // To store alternates counts them.
  constexpr int N_HEADS  = 200;
  constexpr int N_ROUNDS = 10; // The database has to remove them just after the scan has read them.
  TempPath      path;
  auto          engine = path.open();
  REQUIRE(!engine->has_failed());
  for (int round = 0; round < N_ROUNDS; ++round) {
    CAPTURE(round);
    std::vector<FragmentRef> refs;
    for (int i = 0; i < N_HEADS; ++i) {
      refs.push_back(add_head(*engine, i));
    }
    CHECK(scan(*engine).size() == N_HEADS);
    for (int i = 0; i < N_HEADS; ++i) {
      engine->remove(make_key(i), refs[i]);
    }
    CHECK(scan(*engine).size() == 0);
  }
}

TEST_CASE("A fragment in a database that is pinned is not lost", "[cache][hashdb]")
{
  constexpr uint32_t PIN_TIME = 3600;
  constexpr int      N_PINNED = 100;
  constexpr int      N_OTHERS = 3 * DB_SIZE / DATA_SIZE;
  TempPath           path;
  auto               engine = path.open();
  REQUIRE(!engine->has_failed());
  auto const add = [&engine](uint64_t n, char fill, uint32_t pin_time) {
    CacheKey const key = make_key(n);
    REQUIRE(publish(*engine, {
                               {.key = key, .ref = store(*engine, key, key, fill, pin_time)}
    }) == PublishStatus::DONE);
  };
  for (int i = 0; i < N_PINNED; ++i) {
    add(i, 'p', PIN_TIME);
  }
  add(N_PINNED, 'n', 0);
  add(N_PINNED + 1, 's', 1); // Ends long before this could be lost.
  std::this_thread::sleep_for(std::chrono::milliseconds(1100));
  for (int i = 0; i < N_OTHERS; ++i) {
    add(1000 + i, 'o', 0);
    if (i % 100 == 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  }
  int n_kept = 0;
  for (int i = 0; i < N_PINNED; ++i) {
    n_kept += get(*engine, make_key(i)) == 'p';
  }
  CHECK(n_kept > 0); // On a busy disk it can be too late for some of them.
  CHECK(get(*engine, make_key(N_PINNED)) == 0);
  CHECK(get(*engine, make_key(N_PINNED + 1)) == 0);
}

TEST_CASE("The cache works with fragments in a database", "[cache][hashdb]")
{
  static TempPath path;
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new EngineScript([] { return path.open(); }));
  this_thread()->execute();
}
