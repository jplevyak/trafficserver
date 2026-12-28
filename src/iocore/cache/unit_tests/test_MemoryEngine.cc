/** @file

  Tests for the engine that stores fragments in memory only.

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
#include "../MemoryEngine.h"

#include <initializer_list>
#include <string>
#include <vector>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int64_t  CAPACITY  = 100 * 1000;
constexpr uint32_t DATA_SIZE = 10 * 1000; ///< So less than ten fit.
constexpr int      N_FIT     = 9;
constexpr uint32_t A_DAY     = 24 * 60 * 60;

CacheKey
make_key(uint64_t n)
{
  CacheKey key;
  CryptoContext().hash_immediate(key, &n, sizeof(n));
  return key;
}

/// Store a fragment that is not a head, and has only @a fill for its data.
FragmentWrite
store(MemoryEngine &engine, CacheKey const &key, char fill, uint32_t pin_time = 0, uint32_t size = DATA_SIZE)
{
  FragmentWrite write;
  write.object_key = make_key(0);
  write.key        = key;
  write.kind       = FragmentKind::BODY;
  write.pin_time   = pin_time;
  write.data       = make_ptr(new_IOBufferBlock());
  write.data->alloc(BUFFER_SIZE_INDEX_FOR_XMALLOC_SIZE(size));
  std::memset(write.data->start(), fill, size);
  write.data->fill(size);
  write.data_size = write.object_size = size;
  REQUIRE(engine.store(write));
  return write;
}

FragmentRef
add(MemoryEngine &engine, CacheKey const &key, char fill, uint32_t pin_time = 0)
{
  FragmentWrite const write = store(engine, key, fill, pin_time);
  REQUIRE(write.status == StoreStatus::STORED);
  REQUIRE(engine.publish(key, {
                                {.key = key, .ref = write.ref}
  }) == PublishStatus::DONE);
  return write.ref;
}

/// What is found by a key, which is 0 for nothing.
char
get(MemoryEngine &engine, CacheKey const &key, FragmentKind kind = FragmentKind::BODY)
{
  FragmentRead read;
  read.key  = key;
  read.kind = kind;
  REQUIRE(engine.read(read));
  if (read.status == FragmentStatus::ABSENT) {
    return 0;
  }
  REQUIRE(read.status == FragmentStatus::FOUND);
  REQUIRE(read.found.data_size == DATA_SIZE);
  CHECK(read.found.data()[0] == read.found.data()[DATA_SIZE - 1]);
  return read.found.data()[0];
}
} // end anonymous namespace

TEST_CASE("A fragment in memory is found once it is published", "[cache][memory]")
{
  MemoryEngine        engine{CAPACITY};
  CacheKey const      key   = make_key(1);
  FragmentWrite const write = store(engine, key, 'a');
  CHECK(get(engine, key) == 0);
  CHECK(!engine.may_have(key));

  REQUIRE(engine.publish(key, {
                                {.key = key, .ref = write.ref}
  }) == PublishStatus::DONE);
  CHECK(get(engine, key) == 'a');
  CHECK(engine.may_have(key));
  CHECK(engine.bytes_used() > DATA_SIZE);

  engine.remove(key, write.ref);
  CHECK(get(engine, key) == 0);
  CHECK(engine.bytes_used() == 0);
}

TEST_CASE("Only what is still stored is replaced or removed in memory", "[cache][memory]")
{
  MemoryEngine      engine{CAPACITY};
  CacheKey const    key   = make_key(1);
  FragmentRef const old   = add(engine, key, 'a');
  FragmentRef const newer = store(engine, key, 'b').ref;
  FragmentRef const last  = store(engine, key, 'c').ref;

  REQUIRE(engine.publish(key, {
                                {.key = key, .ref = newer, .old = old, .needs_old = true}
  }) == PublishStatus::DONE);
  CHECK(engine.publish(key, {
                              {.key = key, .ref = last, .old = old, .needs_old = true}
  }) == PublishStatus::REFUSED);
  engine.remove(key, old);
  CHECK(get(engine, key) == 'b');
  REQUIRE(engine.publish(key, {
                                {.key = key, .ref = last, .old = old}
  }) == PublishStatus::DONE);
  CHECK(get(engine, key) == 'c');
}

TEST_CASE("A head in memory that is replaced can be published by another key", "[cache][memory]")
{
  MemoryEngine      engine{CAPACITY};
  CacheKey const    key = make_key(1), other = make_key(2);
  FragmentRef const old  = add(engine, key, 'a');
  FragmentRef const head = store(engine, key, 'b').ref;
  REQUIRE(engine.publish(key, {
                                {.key = key, .ref = head, .old = old, .needs_old = true},
                                {.key = other, .ref = old}
  }) == PublishStatus::DONE);
  CHECK(get(engine, key) == 'b');
  CHECK(get(engine, other) == 'a');

  engine.remove(key, head);
  engine.remove(other, old);
  CHECK(engine.bytes_used() == 0);
}

TEST_CASE("The fragments in memory that were not used for longest are lost", "[cache][memory]")
{
  MemoryEngine engine{CAPACITY};
  for (int i = 0; i < N_FIT; ++i) {
    add(engine, make_key(i), 'a' + i);
  }
  CHECK(get(engine, make_key(0)) == 'a');

  FragmentRead read; // Is not disturbed by what is lost.
  read.key = make_key(2);
  REQUIRE(engine.read(read));
  add(engine, make_key(N_FIT), 'x');
  add(engine, make_key(N_FIT + 1), 'y');
  CHECK(get(engine, make_key(0)) == 'a');
  CHECK(get(engine, make_key(1)) == 0);
  CHECK(get(engine, make_key(2)) == 'c');
  CHECK(get(engine, make_key(3)) == 0);
  CHECK(engine.bytes_used() <= CAPACITY);

  for (int i = 0; i < N_FIT; ++i) {
    add(engine, make_key(100 + i), 'z');
  }
  CHECK(get(engine, make_key(2)) == 0);
  CHECK(read.found.data()[DATA_SIZE - 1] == 'c');
}

TEST_CASE("Finding the first fragment of a body keeps the rest in memory", "[cache][memory]")
{
  constexpr int         N_PARTS = 4;
  MemoryEngine          engine{CAPACITY};
  std::vector<CacheKey> keys{make_key(1)};
  while (keys.size() < N_PARTS) {
    CacheKey next;
    next_CacheKey(&next, &keys.back());
    keys.push_back(next);
  }
  for (CacheKey const &key : keys) {
    add(engine, key, 'a');
  }
  for (int i = N_PARTS; i < N_FIT; ++i) {
    add(engine, make_key(100 + i), 'b');
  }
  REQUIRE(get(engine, keys[0], FragmentKind::EARLIEST) == 'a');
  for (int i = N_PARTS; i < N_FIT; ++i) {
    add(engine, make_key(200 + i), 'c');
  }
  for (CacheKey const &key : keys) {
    CHECK(get(engine, key) == 'a');
  }
}

TEST_CASE("A fragment in memory that is pinned is not lost", "[cache][memory]")
{
  MemoryEngine engine{CAPACITY};
  add(engine, make_key(0), 'p', A_DAY);
  for (int i = 1; i <= 3 * N_FIT; ++i) {
    add(engine, make_key(i), 'a');
  }
  CHECK(get(engine, make_key(0)) == 'p');

  // There is no room once all of it is.
  for (int i = 1; i < N_FIT; ++i) {
    add(engine, make_key(100 + i), 'p', A_DAY);
  }
  CHECK(store(engine, make_key(200), 'a').status == StoreStatus::FAILED);
  CHECK(get(engine, make_key(0)) == 'p');
}

TEST_CASE("A fragment that is larger than the memory is refused", "[cache][memory]")
{
  MemoryEngine engine{CAPACITY};
  add(engine, make_key(0), 'a');
  CHECK(store(engine, make_key(1), 'b', 0, CAPACITY).status == StoreStatus::FAILED);
  CHECK(get(engine, make_key(0)) == 'a');
}

TEST_CASE("The cache works with fragments in memory only", "[cache][memory]")
{
  init_cache(256 * 1024 * 1024);
  this_ethread()->schedule_imm(new EngineScript([] { return std::make_unique<MemoryEngine>(64 * 1024 * 1024); }));
  this_thread()->execute();
}
