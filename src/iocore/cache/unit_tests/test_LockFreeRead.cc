/** @file

  Unit tests for finding out without the stripe lock that there is nothing to read.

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
      rsb->direntries_used     = ts::Metrics::Gauge::createPtr("unit_test.direntries.used");
      rsb->directory_collision = ts::Metrics::Counter::createPtr("unit_test.directory_collision");
    }
    sm.set_cache_vol(&vol);
    sm.clear_dir();
    // Makes the entries from entry() valid, and those from stale_entry() not.
    sm.directory.header->agg_pos = sm.directory.header->write_pos += 8 * CACHE_BLOCK_SIZE;
    sm.publish_position();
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

/// Looks for an object as a reader does: for a writer before and after the directory entry.
Presence
look_up(StripeSM const &stripe, CacheKey const &key, Dir *found)
{
  uint64_t const writers = stripe.shard.open_dir.writers_of(key);
  if (OpenDir::is_any(writers)) {
    return Presence::UNKNOWN;
  }
  Presence const presence = stripe.find_entry(&key, found);
  return presence == Presence::ABSENT && stripe.shard.open_dir.writers_of(key) != writers ? Presence::UNKNOWN : presence;
}

bool
is_absent(StripeSM const &stripe, CacheKey const &key)
{
  Dir found;
  return look_up(stripe, key, &found) == Presence::ABSENT;
}

/// Something that can have an object open for writing.
class Writer
{
public:
  Writer(StripeSM &stripe, CacheKey const &key) : _stripe(stripe)
  {
    _vc.shard     = &stripe.shard;
    _vc.mutex     = stripe.mutex;
    _vc.first_key = key;
  }

  void
  open()
  {
    OpenDir::Lock lock{_stripe.shard.open_dir, _vc.first_key};
    ink_release_assert(_stripe.shard.open_dir.open_write(&_vc, true, 10));
  }

  void
  close()
  {
    _stripe.shard.close_write(&_vc);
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

  REQUIRE(is_absent(sm, key));

  SECTION("until it has an entry, and after that is removed")
  {
    dir.insert(&key, &sm, &entry);
    CHECK(!is_absent(sm, key));
    dir.remove(&key, &sm, &entry);
    CHECK(is_absent(sm, key));
  }

  SECTION("unless its entry is far along the chain")
  {
    for (uint32_t i = 0; i < 20; ++i) {
      CacheKey const other = key_for(stripe, 3, 0x200 + i);
      dir.insert(&other, &sm, &entry);
    }
    CHECK(is_absent(sm, key));
    dir.insert(&key, &sm, &entry);
    CHECK(!is_absent(sm, key));
  }

  SECTION("while there are entries in other buckets and with other tags")
  {
    CacheKey const other_bucket = key_for(stripe, 4, 0x123);
    CacheKey const other_tag    = key_for(stripe, 3, 0x124);
    dir.insert(&other_bucket, &sm, &entry);
    dir.insert(&other_tag, &sm, &entry);
    CHECK(is_absent(sm, key));
  }

  SECTION("unless a stale entry could be for it, as the lock is needed to know that it is stale")
  {
    Dir const stale{stripe.stale_entry()};
    REQUIRE(!sm.dir_valid(&stale));
    dir.insert(&key, &sm, &stale);
    CHECK(!is_absent(sm, key));
    dir.cleanup(&sm);
    CHECK(is_absent(sm, key));
  }

  SECTION("unless it is being written, until the last writer is done")
  {
    Writer first{sm, key}, second{sm, key};
    first.open();
    CHECK(!is_absent(sm, key));
    second.open();
    first.close();
    CHECK(!is_absent(sm, key));
    second.close();
    CHECK(is_absent(sm, key));
  }

  SECTION("unless it was written since the reader looked for writers, though that writer has left")
  {
    uint64_t const before = sm.shard.open_dir.writers_of(key);
    Writer         writer{sm, key};
    writer.open();
    writer.close();
    CHECK(!OpenDir::is_any(sm.shard.open_dir.writers_of(key)));
    CHECK(sm.shard.open_dir.writers_of(key) != before);
    CHECK(is_absent(sm, key));
  }

  SECTION("whatever is being written, if that is counted elsewhere")
  {
    Writer writer{sm, key_for(stripe, 3, 0x123, 8)};
    writer.open();
    CHECK(is_absent(sm, key));
    writer.close();
  }

  SECTION("unless the segment is changing, which may be in several steps")
  {
    {
      Directory::Change outer{dir.versions[0]};
      CHECK(!is_absent(sm, key));
      {
        Directory::Change inner{dir.versions[0]};
        CHECK(!is_absent(sm, key));
      }
      CHECK(!is_absent(sm, key));
    }
    CHECK(is_absent(sm, key));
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
    CHECK(!is_absent(sm, key));
    dir_set_next(last, 0);
  }
}

TEST_CASE("A writer replaces the head that it read, whatever has become of that")
{
  TestStripe        stripe;
  StripeSM         &sm        = stripe.sm;
  Directory        &dir       = sm.directory;
  FragmentEngine   &fragments = *sm.shard.fragments;
  CacheKey const    key       = key_for(stripe, 3, 0x123, 7);
  CacheKey const    body      = key_for(stripe, 4, 0x124, 7);
  Dir const         old_entry{stripe.entry(1)}, moved_entry{stripe.entry(2)}, new_entry{stripe.entry(3)};
  FragmentRef const old_head = StripeEngine::ref_to(old_entry), new_head = StripeEngine::ref_to(new_entry);

  auto const entries_of = [&](CacheKey const &k) {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    std::vector<int64_t> offsets;
    Dir                  entry;
    Dir const           *last = nullptr;
    while (dir.probe(&k, &sm, &entry, &last)) {
      offsets.push_back(dir_offset(&entry));
    }
    return offsets;
  };
  auto const change = [&](auto f) {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    f();
  };
  using Offsets = std::vector<int64_t>;

  Writer writer{sm, key};
  writer.open();
  change([&] { dir.insert(&key, &sm, &old_entry); });

  SECTION("it is there")
  {
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head, true},
                                   {body, old_head}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key) == Offsets{3});
    CHECK(entries_of(body) == Offsets{1});
  }

  SECTION("it was moved")
  {
    change([&] {
      REQUIRE(dir.overwrite(&key, &sm, &moved_entry, &old_entry));
      sm.stripe_engine.tell_moved(key, old_entry, moved_entry);
    });
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head, true},
                                   {body, old_head}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key) == Offsets{3});
    CHECK(entries_of(body) == Offsets{2});
  }

  SECTION("it is gone")
  {
    change([&] { dir.remove(&key, &sm, &old_entry); });
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head, true},
                                   {body, old_head}
    }) == PublishStatus::REFUSED);
    CHECK(entries_of(key).empty());
    CHECK(entries_of(body).empty());
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key) == Offsets{3});
  }

  SECTION("it is to be removed")
  {
    CHECK(fragments.publish(key, {
                                   {key, {}, old_head, true}
    }) == PublishStatus::DONE);
    CHECK(entries_of(key).empty());
    CHECK(fragments.publish(key, {
                                   {key, {}, old_head, true}
    }) == PublishStatus::REFUSED);
  }

  SECTION("the stripe is busy")
  {
    StripeLockHolder holder(sm.mutex.get());
    REQUIRE(holder.held());
    CHECK(fragments.publish(key, {
                                   {key, new_head, old_head}
    }) == PublishStatus::BUSY);
    holder.release();
    CHECK(entries_of(key) == Offsets{1});
  }

  writer.close();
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
          my_wrong   += is_absent(sm, stable[b]);
          my_hidden  += is_absent(sm, rewritten[b]);
          my_missing += is_absent(sm, missing[b]);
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

TEST_CASE("An object is found if its entry is certainly valid")
{
  constexpr int64_t AGG_BLOCKS = AGG_SIZE / CACHE_BLOCK_SIZE;
  constexpr int64_t WRITTEN    = 1000; ///< The block that the write position is at.

  struct EntryCase {
    char const *description;
    int64_t     block;    ///< Where the document is.
    bool        is_older; ///< Whether it was written before the last time that the stripe was full.
    Presence    presence;
  };
  constexpr bool IS_OLDER = true, IS_NEWER = false;
  auto const     test  = GENERATE(values<EntryCase>({
    {"the first document",                     0,                        IS_NEWER, Presence::FOUND  },
    {"the last document written",              WRITTEN - 1,              IS_NEWER, Presence::FOUND  },
    {"newer than what was written",            WRITTEN,                  IS_NEWER, Presence::UNKNOWN},
    {"overwritten",                            WRITTEN - 1,              IS_OLDER, Presence::UNKNOWN},
    {"next to be overwritten",                 WRITTEN,                  IS_OLDER, Presence::UNKNOWN},
    {"the last that can be overwritten soon",  WRITTEN + AGG_BLOCKS - 1, IS_OLDER, Presence::UNKNOWN},
    {"the first that is not overwritten soon", WRITTEN + AGG_BLOCKS,     IS_OLDER, Presence::FOUND  },
  }));
  bool const     phase = GENERATE(false, true);
  CAPTURE(test.description, phase);

  TestStripe stripe;
  StripeSM  &sm = stripe.sm;
  SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
  sm.directory.header->phase   = phase;
  sm.directory.header->agg_pos = sm.directory.header->write_pos = sm.start + WRITTEN * CACHE_BLOCK_SIZE;
  sm.publish_position();

  CacheKey const key   = key_for(stripe, 3, 0x123, 7);
  Dir            entry = stripe.entry(test.block + 1);
  dir_set_phase(&entry, test.is_older != phase);
  dir_set_approx_size(&entry, 100000);
  sm.directory.insert(&key, &sm, &entry);

  Dir found;
  REQUIRE(look_up(sm, key, &found) == test.presence);
  if (test.presence == Presence::FOUND) {
    CHECK(sm.dir_agg_valid(&found));
    CHECK(dir_offset(&found) == test.block + 1);
    CHECK(dir_phase(&found) == dir_phase(&entry));
    CHECK(dir_approx_size(&found) == dir_approx_size(&entry));

    Writer writer{sm, key};
    writer.open();
    CHECK(look_up(sm, key, &found) == Presence::UNKNOWN);
    writer.close();
    CHECK(look_up(sm, key, &found) == Presence::FOUND);
  }
}

// Each state of the directory has its own offset for the key, or has none after the stripe wraps around. What a reader finds
// has to be from a state that there was during the call.
TEST_CASE("What is found was there during the call")
{
  constexpr int  READERS  = 4;
  constexpr auto DURATION = std::chrono::seconds(3);
  constexpr int  WRAP     = 16; ///< The stripe wraps around once in this many states.

  TestStripe     stripe;
  StripeSM      &sm     = stripe.sm;
  Directory     &dir    = sm.directory;
  CacheKey const key    = key_for(stripe, 0, 0x100, 1);
  int64_t const  blocks = (sm.skip + sm.len - sm.start) / CACHE_BLOCK_SIZE - 1;
  REQUIRE(blocks > 1 << 16); // so that it takes more than one word of the entry
  auto offset_in = [=](int64_t state) -> int64_t { return state % WRAP == 0 ? 0 : 1 + state * 7919 % (blocks - 1); };

  std::atomic<bool>    is_done{false};
  std::atomic<int64_t> begun{0}, done{0}; ///< The latest state that there may be, and that there is.
  std::atomic<int64_t> wrong{0}, found{0}, absent{0}, wrong_absent{0};

  auto set_position = [&](off_t block) {
    dir.header->agg_pos = dir.header->write_pos = sm.start + block * CACHE_BLOCK_SIZE;
    sm.publish_position();
  };
  {
    SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
    set_position(blocks);
  }

  std::vector<std::thread> readers;
  for (int i = 0; i < READERS; ++i) {
    readers.emplace_back([&] {
      int64_t my_wrong = 0, my_found = 0, my_absent = 0, my_wrong_absent = 0;
      while (!is_done.load(std::memory_order_relaxed)) {
        Dir            entry;
        int64_t const  first    = done.load(std::memory_order_acquire);
        Presence const presence = look_up(sm, key, &entry);
        // Not to be loaded before what look_up() reads.
        std::atomic_thread_fence(std::memory_order_acquire);
        int64_t const last = begun.load(std::memory_order_acquire);
        if (presence == Presence::UNKNOWN) {
          continue;
        }
        int64_t const offset   = presence == Presence::FOUND ? dir_offset(&entry) : 0;
        bool          is_right = false;
        for (int64_t state = first; state <= last && !is_right; ++state) {
          is_right = offset_in(state) == offset;
        }
        if (presence == Presence::FOUND) {
          ++my_found;
          my_wrong += !is_right;
        } else {
          ++my_absent;
          my_wrong_absent += !is_right;
        }
      }
      wrong        += my_wrong;
      found        += my_found;
      absent       += my_absent;
      wrong_absent += my_wrong_absent;
    });
  }

  Dir        current;
  int64_t    state = 0;
  auto const end   = std::chrono::steady_clock::now() + DURATION;
  while (std::chrono::steady_clock::now() < end) {
    ++state;
    {
      SCOPED_MUTEX_LOCK(lock, sm.mutex, this_ethread());
      begun.store(state, std::memory_order_seq_cst);
      if (int64_t const offset = offset_in(state); offset == 0) {
        dir.header->phase = !dir.header->phase;
        set_position(0);
        // As in agg_wrap(): what was written last time around goes, or it would look valid once the position is past it.
        dir.remove(&key, &sm, &current);
        dir.cleanup(&sm);
        set_position(blocks);
      } else {
        Dir const next = stripe.entry(offset);
        if (state % WRAP == 1) {
          dir.insert(&key, &sm, &next);
        } else {
          dir.overwrite(&key, &sm, &next, &current);
        }
        current = next;
      }
      done.store(state, std::memory_order_release);
    }
    for (int spin = state % 64; spin > 0; --spin) {
      std::atomic_signal_fence(std::memory_order_seq_cst);
    }
  }
  is_done = true;
  for (auto &t : readers) {
    t.join();
  }

  CAPTURE(state, found.load(), absent.load());
  CHECK(wrong == 0);
  CHECK(wrong_absent == 0);
  // It has to work while there are changes, not only be safe.
  CHECK(found > 0);
}
