/** @file

  Unit tests for finding out without the stripe lock that there is nothing to read.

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
#include "test_doubles.h"

#include "../P_CacheInternal.h"

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <vector>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
/// A stripe outside the cache, with one directory segment, so that every change is to the segment that is read.
struct TestStripe {
  CacheVol  vol;
  CacheDisk disk;
  StripeSM  sm{prepared(disk), 12800, 0};

  TestStripe()
  {
    for (CacheStatsBlock *rsb : {&cache_rsb, &vol.vol_rsb}) {
      rsb->direntries_used = ts::Metrics::Gauge::createPtr("unit_test.direntries.used");
    }
    sm.cache_vol = &vol;
    sm.clear_dir();
    // Makes the entries from entry() valid, and those from stale_entry() not.
    sm.directory.header->agg_pos = sm.directory.header->write_pos += 1024;
    REQUIRE(sm.directory.segments == 1);
  }

  static CacheDisk *
  prepared(CacheDisk &d)
  {
    init_disk(d);
    return &d;
  }

  Dir
  entry(int64_t offset = 1) const
  {
    Dir dir;
    dir_set_offset(&dir, offset);
    dir_set_phase(&dir, sm.directory.header->phase);
    return dir;
  }

  Dir
  stale_entry() const
  {
    return entry(1000);
  }
};

/// A key for a bucket, where @a tag is what its directory entry is known by.
CacheKey
key_for(TestStripe const &stripe, uint32_t bucket, uint32_t tag, uint32_t writer_index = 0)
{
  ink_release_assert(bucket < stripe.sm.directory.buckets);
  CacheKey key;
  key.u32[0] = 0;
  key.u32[1] = bucket;
  key.u32[2] = tag;
  key.u32[3] = writer_index;
  return key;
}

/// Something that can have an object open for writing.
class Writer
{
public:
  Writer(StripeSM &stripe, CacheKey const &key) : _stripe(stripe)
  {
    _vc.stripe    = &stripe;
    _vc.mutex     = stripe.mutex;
    _vc.first_key = key;
  }

  void
  open()
  {
    ink_release_assert(_stripe.open_dir.open_write(&_vc, true, 10));
  }

  void
  close()
  {
    _stripe.close_write(&_vc);
  }

private:
  StripeSM &_stripe;
  FakeVC    _vc;
};

} // namespace

TEST_CASE("A key with nothing stored or being written is absent")
{
  TestStripe     stripe;
  StripeSM      &sm  = stripe.sm;
  Directory     &dir = sm.directory;
  CacheKey const key = key_for(stripe, 3, 0x123, 7);
  Dir const      entry{stripe.entry()};
  SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());

  REQUIRE(sm.is_absent(&key));

  SECTION("until it has an entry, and after that is removed")
  {
    dir.insert(&key, &sm, &entry);
    CHECK(!sm.is_absent(&key));
    dir.remove(&key, &sm, &entry);
    CHECK(sm.is_absent(&key));
  }

  SECTION("unless its entry is far along the chain")
  {
    for (uint32_t i = 0; i < 20; ++i) {
      CacheKey const other = key_for(stripe, 3, 0x200 + i);
      dir.insert(&other, &sm, &entry);
    }
    CHECK(sm.is_absent(&key));
    dir.insert(&key, &sm, &entry);
    CHECK(!sm.is_absent(&key));
  }

  SECTION("while there are entries in other buckets and with other tags")
  {
    CacheKey const other_bucket = key_for(stripe, 4, 0x123);
    CacheKey const other_tag    = key_for(stripe, 3, 0x124);
    dir.insert(&other_bucket, &sm, &entry);
    dir.insert(&other_tag, &sm, &entry);
    CHECK(sm.is_absent(&key));
  }

  SECTION("unless a stale entry could be for it, as the lock is needed to know that it is stale")
  {
    Dir const stale{stripe.stale_entry()};
    REQUIRE(!sm.dir_valid(&stale));
    dir.insert(&key, &sm, &stale);
    CHECK(!sm.is_absent(&key));
    dir.cleanup(&sm);
    CHECK(sm.is_absent(&key));
  }

  SECTION("unless it is being written, until the last writer is done")
  {
    Writer first{sm, key}, second{sm, key};
    first.open();
    CHECK(!sm.is_absent(&key));
    second.open();
    first.close();
    CHECK(!sm.is_absent(&key));
    second.close();
    CHECK(sm.is_absent(&key));
  }

  SECTION("whatever is being written, if that is counted elsewhere")
  {
    Writer writer{sm, key_for(stripe, 3, 0x123, 8)};
    writer.open();
    CHECK(sm.is_absent(&key));
    writer.close();
  }

  SECTION("unless the segment is changing, which may be in several steps")
  {
    {
      Directory::Change outer{dir.versions[0]};
      CHECK(!sm.is_absent(&key));
      {
        Directory::Change inner{dir.versions[0]};
        CHECK(!sm.is_absent(&key));
      }
      CHECK(!sm.is_absent(&key));
    }
    CHECK(sm.is_absent(&key));
  }

  SECTION("unless the chain can not be followed")
  {
    for (uint32_t i = 0; i < 3; ++i) {
      CacheKey const other = key_for(stripe, 3, 0x200 + i);
      dir.insert(&other, &sm, &entry);
    }
    Dir *seg  = dir.get_segment(0);
    Dir *last = dir_bucket(3, seg);
    while (dir_next(last)) {
      last = next_dir(last, seg);
    }
    bool const    is_loop = GENERATE(true, false); // otherwise a link to past the end of the segment
    int64_t const next    = is_loop ? dir_to_offset(last, seg) : static_cast<int64_t>(dir.buckets * DIR_DEPTH);
    CAPTURE(next);
    REQUIRE(next <= UINT16_MAX);
    dir_set_next(last, next);
    CHECK(!sm.is_absent(&key));
    dir_set_next(last, 0);
  }
}

// Readers never hold the lock here, and the writer only changes the few buckets that they read.
TEST_CASE("What can be read is never absent while the directory changes")
{
  constexpr uint32_t BUCKETS   = 2;
  constexpr int      READERS   = 4;
  constexpr auto     DURATION  = std::chrono::seconds(3);
  constexpr uint32_t STABLE    = 0x100;
  constexpr uint32_t REWRITTEN = 0x200;
  constexpr uint32_t OTHER     = 0x300;
  constexpr uint32_t MISSING   = 0x400;

  TestStripe stripe;
  StripeSM  &sm  = stripe.sm;
  Directory &dir = sm.directory;

  std::atomic<bool>    is_done{false};
  std::atomic<int64_t> wrong{0}, hidden{0}, found_missing{0}, tries{0};

  {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    Dir const entry{stripe.entry()};
    for (uint32_t b = 0; b < BUCKETS; ++b) {
      // Before the stable one in its chain, so that removing these moves it, or changes what leads to it.
      for (uint32_t tag : {OTHER, OTHER + 1, REWRITTEN, STABLE}) {
        CacheKey const key = key_for(stripe, b, tag, b);
        dir.insert(&key, &sm, &entry);
      }
    }
  }

  std::vector<std::thread> readers;
  for (int i = 0; i < READERS; ++i) {
    std::vector<CacheKey> stable, rewritten, missing;
    for (uint32_t b = 0; b < BUCKETS; ++b) {
      stable.push_back(key_for(stripe, b, STABLE, 100));
      rewritten.push_back(key_for(stripe, b, REWRITTEN, b));
      missing.push_back(key_for(stripe, b, MISSING, 101));
    }
    readers.emplace_back([&, stable, rewritten, missing] {
      int64_t my_wrong = 0, my_hidden = 0, my_missing = 0, my_tries = 0;
      while (!is_done.load(std::memory_order_relaxed)) {
        for (uint32_t b = 0; b < BUCKETS; ++b) {
          my_wrong   += sm.is_absent(&stable[b]);
          my_hidden  += sm.is_absent(&rewritten[b]);
          my_missing += sm.is_absent(&missing[b]);
          ++my_tries;
        }
      }
      wrong         += my_wrong;
      hidden        += my_hidden;
      found_missing += my_missing;
      tries         += my_tries;
    });
  }

  std::vector<std::unique_ptr<Writer>> writers;
  for (uint32_t b = 0; b < BUCKETS; ++b) {
    writers.push_back(std::make_unique<Writer>(sm, key_for(stripe, b, REWRITTEN, b)));
  }

  Dir const  entry{stripe.entry()}, stale{stripe.stale_entry()};
  auto const end     = std::chrono::steady_clock::now() + DURATION;
  int64_t    changes = 0;
  for (; std::chrono::steady_clock::now() < end; ++changes) {
    uint32_t const b      = changes % BUCKETS;
    CacheKey const other  = key_for(stripe, b, OTHER + changes / BUCKETS % 2, b);
    CacheKey const key    = key_for(stripe, b, REWRITTEN, b);
    Writer        &writer = *writers[b];
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      dir.remove(&other, &sm, &entry);
      writer.open();
    }
    // In between it is only known to be there by its writer, and then again by its entry.
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      dir.remove(&key, &sm, &entry);
      dir.insert(&other, &sm, &stale);
      if (changes % 64 < BUCKETS) {
        dir.clean_segment(0, &sm);
      } else {
        dir.remove(&other, &sm, &stale);
      }
    }
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      dir.insert(&key, &sm, &entry);
      writer.close();
      dir.insert(&other, &sm, &entry);
    }
  }
  is_done = true;
  for (auto &t : readers) {
    t.join();
  }

  CAPTURE(changes, tries.load(), found_missing.load());
  CHECK(wrong == 0);
  CHECK(hidden == 0);
  // It has to work while there are changes, not only be safe.
  CHECK(found_missing > 0);
}
