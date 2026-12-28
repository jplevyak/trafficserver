/** @file

  Tests that a cache goes on without a volume that is not on the disks once the engine of that fails.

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
#include "../MemoryEngine.h"
#include "../P_CacheHosting.h"
#include "../P_CacheVol.h"
#include "tscore/Layout.h"

#include <atomic>
#include <filesystem>
#include <fstream>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include <unistd.h>

// Required by main.h
int  cache_vols           = 1;
bool reuse_existing_cache = false;

extern Queue<CacheVol> cp_list;

namespace
{
constexpr int        N_KEYS        = 2000;
constexpr int        MAX_POLLS     = 2000;
constexpr ink_hrtime POLL_INTERVAL = HRTIME_MSECONDS(5);
constexpr int64_t    MB            = 1024 * 1024;

/// Fails when it is told to.
class FragileEngine : public MemoryEngine
{
public:
  using MemoryEngine::MemoryEngine;

  bool
  has_failed() const override
  {
    return is_broken;
  }

  std::atomic<bool> is_broken{false};
};

CacheVol *
volume(int number)
{
  for (CacheVol *cp = cp_list.head; cp; cp = cp->link.next) {
    if (cp->vol_number == number) {
      return cp;
    }
  }
  return nullptr;
}

/// @return The numbers of the volumes that objects go to. @a record is that of a remap rule, if any.
std::set<int>
volumes_used(CacheHostRecord const *record = nullptr)
{
  std::set<int> volumes;
  for (uint64_t i = 0; i < N_KEYS; ++i) {
    CacheKey key;
    CryptoContext().hash_immediate(key, &i, sizeof(i));
    volumes.insert(theCache->key_to_shard(&key, "www.example.com", record)->cache_vol->vol_number);
  }
  return volumes;
}

/// Breaks one volume after the other, and looks at where objects go.
class BreakVolumes : public CacheInit
{
public:
  int
  cache_init_success_callback(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */) override
  {
    char error[256];
    _rule.reset(createCacheHostRecord("1", error, sizeof(error)));
    REQUIRE(_rule != nullptr);
    for (int number : {1, 2}) {
      REQUIRE(volume(number) != nullptr);
      REQUIRE(volume(number)->num_vols > 1);
      for (int i = 0; i < volume(number)->num_vols; ++i) {
        CacheShard *shard  = volume(number)->shards[i];
        auto       *engine = new FragileEngine(shard->fragments->capacity());
        delete shard->fragments;
        shard->fragments = engine;
        _engines[number - 1].push_back(engine);
      }
    }
    SET_HANDLER(&BreakVolumes::_next);
    this_ethread()->schedule_imm(this);
    return 0;
  }

private:
  int
  _next(int /* event ATS_UNUSED */, void * /* data ATS_UNUSED */)
  {
    switch (_step) {
    case 0:
      CHECK(volumes_used() == std::set{1, 2});
      CHECK(volumes_used(_rule.get()) == std::set{1});
      CHECK(_total(1) == 512 * MB);
      // Nothing has failed, so nothing changes.
      CacheProcessor::engine_failed();
      _break(1, 1);
      break;
    case 1:
      // The rest of the volume is still used.
      if (_total(1) == 512 * MB) {
        return _wait();
      }
      CHECK(_total(1) == 512 * MB - _engines[0][0]->capacity());
      CHECK(volumes_used() == std::set{1, 2});
      CHECK(volumes_used(_rule.get()) == std::set{1});
      _break(1, _engines[0].size());
      break;
    case 2:
      if (_total(1) > 0) {
        return _wait();
      }
      CHECK(volumes_used() == std::set{2});
      CHECK(volumes_used(_rule.get()) == std::set{2});
      default_volumes_host_rec = _rule.get();
      CHECK(volumes_used() == std::set{2});
      default_volumes_host_rec = nullptr;
      CHECK(_total(2) == 256 * MB);
      CHECK(cacheProcessor.has_online_storage());
      CHECK(CacheProcessor::IsCacheReady(CACHE_FRAG_TYPE_HTTP));
      _break(2, _engines[1].size());
      break;
    default:
      if (CacheProcessor::IsCacheReady(CACHE_FRAG_TYPE_HTTP)) {
        return _wait();
      }
      CHECK(_total(2) == 0);
      CHECK(!cacheProcessor.has_online_storage());
      TEST_DONE();
      delete this;
      return EVENT_DONE;
    }
    ++_step;
    _polls = 0;
    this_ethread()->schedule_imm(this);
    return EVENT_CONT;
  }

  int
  _wait()
  {
    REQUIRE(++_polls < MAX_POLLS);
    this_ethread()->schedule_in(this, POLL_INTERVAL);
    return EVENT_CONT;
  }

  /// Have the first engines of a volume fail. Each says so, at the same time as the others.
  void
  _break(int number, size_t n_engines)
  {
    for (size_t i = 0; i < n_engines; ++i) {
      if (!_engines[number - 1][i]->is_broken.exchange(true)) {
        CacheProcessor::engine_failed();
      }
    }
  }

  static int64_t
  _total(int number)
  {
    return ts::Metrics::Gauge::load(volume(number)->vol_rsb.bytes_total);
  }

  int                              _step  = 0;
  int                              _polls = 0;
  std::vector<FragileEngine *>     _engines[2]; ///< Of each volume.
  std::unique_ptr<CacheHostRecord> _rule;       ///< Has only the first volume.
};
} // end anonymous namespace

TEST_CASE("Objects go to the other volumes once an engine fails", "[cache][volume]")
{
  auto const dir = std::filesystem::temp_directory_path() / ("test_EngineFailure." + std::to_string(getpid()));
  std::filesystem::create_directory(dir);
  std::ofstream(dir / "storage.yaml") << R"(
cache:
  volumes:
    - {id: 1, size: 512M, engine: memory}
    - {id: 2, size: 256M, engine: memory}
)";
  Layout::get()->sysconfdir = dir.string();
  auto *test                = new BreakVolumes;
  init_cache(0);
  std::filesystem::remove_all(dir);
  this_ethread()->schedule_imm(test);
  this_thread()->execute();
}
