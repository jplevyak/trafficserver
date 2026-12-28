/** @file

  Tests for the RAM cache in front of an engine that has none.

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
#include "test_engine.h"
#include "../MemoryEngine.h"
#include "../P_RamCache.h"
#include "../RamCacheCLFUS.h"
#include "../RamCachedEngine.h"

#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

extern int64_t cache_config_ram_cache_cutoff;
void           register_cache_stats(CacheStatsBlock *rsb, const std::string &prefix);

namespace
{
constexpr int64_t  CAPACITY  = 100 * 1024 * 1024;
constexpr int64_t  RAM_BYTES = 10 * 1024 * 1024;
constexpr uint32_t DATA_SIZE = 10 * 1000;

/// As an engine with a disk: it answers a read later, with what was there when it was asked.
class SlowEngine final : public FragmentEngine
{
public:
  /// @param[in] waits Whether each answer waits for finish(). If not then it comes from the event loop.
  explicit SlowEngine(bool waits) : _waits(waits) {}

  bool
  try_read(FragmentRead & /* read ATS_UNUSED */) override
  {
    return false;
  }
  bool
  read(FragmentRead &read) override
  {
    ++n_reads;
    _last = new Answer(&read);
    _memory.read(_last->found);
    read.pending = _last;
    read.status  = FragmentStatus::WAITING;
    if (!_waits) {
      _last->event = this_ethread()->schedule_imm(_last);
    }
    return false;
  }
  void
  cancel(FragmentRead &read) override
  {
    if (auto *answer = static_cast<Answer *>(std::exchange(read.pending, nullptr)); answer) {
      if (answer->event) {
        answer->event->cancel();
      }
      delete answer;
    }
    read.status = FragmentStatus::NONE;
  }
  int64_t
  capacity() const override
  {
    return CAPACITY;
  }
  int64_t
  bytes_used() const override
  {
    return _memory.bytes_used();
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
    return _memory.sizes();
  }
  bool
  store(FragmentWrite &write) override
  {
    return _memory.store(write);
  }
  PublishStatus
  publish(CacheKey const &object_key, std::initializer_list<FragmentChange> changes) override
  {
    return _memory.publish(object_key, changes);
  }
  bool
  is_behind() const override
  {
    return false;
  }
  void
  remove(CacheKey const &key, FragmentRef ref) override
  {
    _memory.remove(key, ref);
  }
  bool
  may_have(CacheKey const &key) override
  {
    return _memory.may_have(key);
  }
  bool
  next(FragmentScan &scan) override
  {
    return _memory.next(scan);
  }
  void
  cancel(FragmentScan &scan) override
  {
    _memory.cancel(scan);
  }
  void
  keep(FragmentRef /* ref ATS_UNUSED */) override
  {
  }
  void
  release(FragmentRef /* ref ATS_UNUSED */) override
  {
  }
  bool
  is_locked_here() const override
  {
    return false;
  }

  /// Give the answer to the last read.
  void
  finish()
  {
    _last->handle(0, nullptr);
  }

  int n_reads = 0;

private:
  struct Answer : public Continuation {
    explicit Answer(FragmentRead *read) : Continuation(read->reader->mutex.get()), asked(read)
    {
      SET_HANDLER(&Answer::handle);
      found.key  = read->key;
      found.kind = read->kind;
    }

    int
    handle(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
    {
      Continuation *reader  = asked->reader;
      asked->pending        = nullptr;
      asked->status         = found.status;
      asked->found          = found.found;
      asked->ref            = found.ref;
      asked->is_from_memory = false;
      delete this;
      return reader->handleEvent(FRAGMENT_EVENT_READ, nullptr);
    }

    FragmentRead *asked;
    FragmentRead  found;
    Event        *event = nullptr;
  };

  MemoryEngine _memory{CAPACITY};
  bool         _waits;
  Answer      *_last = nullptr;
};

struct Algorithm {
  char const *description;
  RamCache *(*make)();
  int compress; ///< For @c cache_config_ram_cache_compress.
};
Algorithm const LRU{"LRU", new_RamCacheLRU, CACHE_COMPRESSION_NONE};
Algorithm const S3FIFO{"S3-FIFO", new_RamCacheS3FIFO, CACHE_COMPRESSION_NONE};
Algorithm const CLFUS{"CLFUS", new_RamCacheCLFUS, CACHE_COMPRESSION_NONE};
Algorithm const COMPRESSED{"CLFUS with compression", new_RamCacheCLFUS, CACHE_COMPRESSION_FASTLZ};

/// The LRU and S3-FIFO cannot be destroyed, so all are kept until the process ends.
RamCache *
make_ram_cache(Algorithm const &algorithm, CacheVol *cache_vol)
{
  static std::vector<RamCache *> &all    = *new std::vector<RamCache *>;
  cache_config_ram_cache_compress        = algorithm.compress;
  cache_config_ram_cache_use_seen_filter = 0;
  RamCache *ram_cache                    = all.emplace_back(algorithm.make());
  ram_cache->init(RAM_BYTES, cache_vol);
  return ram_cache;
}

CacheKey
make_key(uint64_t n)
{
  CacheKey key;
  CryptoContext().hash_immediate(key, &n, sizeof(n));
  return key;
}

class FragmentReader : public Continuation
{
public:
  FragmentReader(FragmentEngine &engine, CacheKey const &key) : Continuation(new_ProxyMutex()), _engine(engine)
  {
    read.key    = key;
    read.kind   = FragmentKind::BODY;
    read.reader = this;
    SET_HANDLER(&FragmentReader::handle);
  }

  int
  handle(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    ++n_calls;
    return EVENT_DONE;
  }

  bool
  start()
  {
    return _engine.try_read(read) || _engine.read(read);
  }

  /// What was found, which is 0 for nothing.
  char
  found() const
  {
    if (read.status != FragmentStatus::FOUND) {
      CHECK(read.status == FragmentStatus::ABSENT);
      return 0;
    }
    REQUIRE(read.found.data_size == DATA_SIZE);
    CHECK(read.found.object_size == DATA_SIZE);
    CHECK(read.found.data()[0] == read.found.data()[DATA_SIZE - 1]);
    return read.found.data()[0];
  }

  FragmentRead read;
  int          n_calls = 0;

private:
  FragmentEngine &_engine;
};

/// A RAM cache in front of an engine that waits for each answer.
class Setup
{
public:
  explicit Setup(Algorithm const &algorithm = LRU) : _saved_compress(cache_config_ram_cache_compress)
  {
    register_cache_stats(&_vol->vol_rsb, "unit_test.ram_cached.vol");
    register_cache_stats(&cache_rsb, "unit_test.ram_cached");
    ram_cache = make_ram_cache(algorithm, _vol);
    engine    = std::make_unique<RamCachedEngine>(std::unique_ptr<FragmentEngine>(slow), ram_cache, _vol);
  }
  ~Setup() { cache_config_ram_cache_compress = _saved_compress; }

  FragmentRef
  store(CacheKey const &key, char fill, uint32_t size = DATA_SIZE)
  {
    FragmentWrite write;
    write.object_key = write.key = key;
    write.kind                   = FragmentKind::BODY;
    write.data                   = make_ptr(new_IOBufferBlock());
    write.data->alloc(BUFFER_SIZE_INDEX_FOR_XMALLOC_SIZE(size));
    std::memset(write.data->start(), fill, size);
    write.data->fill(size);
    write.data_size = write.object_size = size;
    REQUIRE(engine->store(write));
    REQUIRE(write.status == StoreStatus::STORED);
    return write.ref;
  }

  FragmentRef
  add(CacheKey const &key, char fill)
  {
    FragmentRef const ref = this->store(key, fill);
    REQUIRE(engine->publish(key, {
                                   {.key = key, .ref = ref}
    }) == PublishStatus::DONE);
    return ref;
  }

  /// @return What is found by a key, which is 0 for nothing.
  char
  get(CacheKey const &key, FragmentRef *ref = nullptr)
  {
    FragmentReader reader{*engine, key};
    SCOPED_MUTEX_LOCK(lock, reader.mutex, this_ethread());
    if (!reader.start()) {
      slow->finish();
      CHECK(reader.n_calls == 1);
    }
    if (ref) {
      *ref = reader.read.ref;
    }
    return reader.found();
  }

  SlowEngine                      *slow      = new SlowEngine(true);
  RamCache                        *ram_cache = nullptr;
  std::unique_ptr<RamCachedEngine> engine;

private:
  static CacheVol &
  volume()
  {
    static CacheVol &vol = *new CacheVol; // The RAM caches still have it at the end.
    return vol;
  }

  CacheVol *_vol = &volume();
  int       _saved_compress;
};

/// Runs the script for all engines with a RAM cache in front of one that answers from the event loop.
void
run_script(Algorithm const &algorithm)
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new EngineScript([&algorithm] {
    CacheVol *vol = gstripes[0]->cache_vol;
    return std::make_unique<RamCachedEngine>(std::make_unique<SlowEngine>(false), make_ram_cache(algorithm, vol), vol);
  }));
  this_thread()->execute();
}
} // end anonymous namespace

TEST_CASE("What was read is found in the RAM cache until it is changed", "[cache][ram_cached]")
{
  Algorithm const algorithm = GENERATE(values({LRU, S3FIFO, CLFUS, COMPRESSED}));
  CAPTURE(algorithm.description);
  Setup             setup{algorithm};
  CacheKey const    key = make_key(1), other = make_key(2);
  FragmentRef const old = setup.add(key, 'a');
  FragmentRef       found;
  CHECK(setup.get(key) == 'a');
  CHECK(setup.slow->n_reads == 1);
  if (algorithm.compress != CACHE_COMPRESSION_NONE) {
    static_cast<RamCacheCLFUS *>(setup.ram_cache)->compress_entries(this_ethread());
  }
  CHECK(setup.get(key, &found) == 'a');
  CHECK(found == old);
  CHECK(setup.slow->n_reads == 1);

  // The old head can be published by another key in the same step.
  FragmentRef const newer = setup.store(key, 'b');
  REQUIRE(setup.engine->publish(key, {
                                       {.key = key, .ref = newer, .old = old, .needs_old = true},
                                       {.key = other, .ref = old}
  }) == PublishStatus::DONE);
  for (int n_reads : {3, 3}) {
    CHECK(setup.get(key, &found) == 'b');
    CHECK(found == newer);
    CHECK(setup.get(other) == 'a');
    CHECK(setup.slow->n_reads == n_reads);
  }

  setup.engine->remove(key, newer);
  CHECK(setup.get(key) == 0);
  CHECK(setup.get(other) == 'a');
}

TEST_CASE("What was read during a change is not kept in the RAM cache", "[cache][ram_cached]")
{
  Setup             setup;
  CacheKey const    key = make_key(1);
  FragmentRef const old = setup.add(key, 'a');
  FragmentReader    reader{*setup.engine, key};
  SCOPED_MUTEX_LOCK(lock, reader.mutex, this_ethread());
  REQUIRE(!reader.start());

  bool const  is_removed = GENERATE(false, true);
  FragmentRef newer;
  CAPTURE(is_removed);
  if (is_removed) {
    setup.engine->remove(key, old);
  } else {
    newer = setup.add(key, 'b');
  }
  setup.slow->finish();
  CHECK(reader.found() == 'a');
  CHECK(setup.get(key) == (is_removed ? 0 : 'b'));
}

TEST_CASE("What the engine has lost is forgotten once a change needs it", "[cache][ram_cached]")
{
  Setup             setup;
  CacheKey const    key = make_key(1);
  FragmentRef const old = setup.add(key, 'a');
  CHECK(setup.get(key) == 'a');
  setup.slow->remove(key, old);
  CHECK(setup.get(key) == 'a');

  FragmentRef const newer = setup.store(key, 'b');
  CHECK(setup.engine->publish(key, {
                                     {.key = key, .ref = newer, .old = old, .needs_old = true}
  }) == PublishStatus::REFUSED);
  CHECK(setup.get(key) == 0);
}

TEST_CASE("The engine sees a read of what is only used in the RAM cache now and then", "[cache][ram_cached]")
{
  constexpr uint32_t WRITE_SIZE = 1024 * 1024;
  Setup              setup;
  CacheKey const     key = make_key(1);
  setup.add(key, 'a');
  int64_t n_written = 0;
  for (int i = 0; n_written < CAPACITY / 2; ++i) {
    CHECK(setup.get(key) == 'a');
    setup.store(make_key(100 + i), 'x', WRITE_SIZE);
    n_written += WRITE_SIZE;
  }
  CHECK(setup.slow->n_reads >= 4);
  CHECK(setup.slow->n_reads <= 6);
}

TEST_CASE("The RAM cache only has what may be read again", "[cache][ram_cached]")
{
  constexpr bool IS_KEPT = true;
  struct Case {
    char const *description;
    int64_t     cutoff;
    bool        is_for_client;
    uint64_t    object_size; ///< As far as the reader knows.
    bool        is_kept;
  };
  auto const test = GENERATE(values<Case>({
    {"small object",      2 * DATA_SIZE, true,  DATA_SIZE,     IS_KEPT },
    {"size is not known", 2 * DATA_SIZE, true,  0,             IS_KEPT },
    {"large object",      2 * DATA_SIZE, true,  2 * DATA_SIZE, !IS_KEPT},
    {"large, not known",  DATA_SIZE,     true,  0,             !IS_KEPT},
    {"no cutoff",         0,             true,  2 * DATA_SIZE, IS_KEPT },
    {"read by a writer",  0,             false, DATA_SIZE,     !IS_KEPT},
  }));
  CAPTURE(test.description);
  Setup         setup;
  int64_t const saved = std::exchange(cache_config_ram_cache_cutoff, test.cutoff);
  setup.add(make_key(1), 'a');
  for (int i = 0; i < 2; ++i) {
    FragmentReader reader{*setup.engine, make_key(1)};
    reader.read.object_size   = test.object_size;
    reader.read.is_for_client = test.is_for_client;
    SCOPED_MUTEX_LOCK(lock, reader.mutex, this_ethread());
    if (!reader.start()) {
      setup.slow->finish();
    }
    CHECK(reader.found() == 'a');
    CHECK(reader.read.is_from_memory == (i > 0 && test.is_kept));
  }
  cache_config_ram_cache_cutoff = saved;
}

TEST_CASE("A reader that waits behind the RAM cache can go away", "[cache][ram_cached]")
{
  Setup          setup;
  CacheKey const key = make_key(1);
  setup.add(key, 'a');
  FragmentReader reader{*setup.engine, key};
  SCOPED_MUTEX_LOCK(lock, reader.mutex, this_ethread());
  REQUIRE(!reader.start());
  setup.engine->cancel(reader.read);
  CHECK(reader.read.status == FragmentStatus::NONE);
  CHECK(reader.n_calls == 0);
  CHECK(setup.get(key) == 'a');
}

TEST_CASE("The cache works with an LRU in front of an engine", "[cache][ram_cached]")
{
  run_script(LRU);
}

TEST_CASE("The cache works with S3-FIFO in front of an engine", "[cache][ram_cached]")
{
  run_script(S3FIFO);
}

TEST_CASE("The cache works with compressed CLFUS in front of an engine", "[cache][ram_cached]")
{
  run_script(COMPRESSED);
}
