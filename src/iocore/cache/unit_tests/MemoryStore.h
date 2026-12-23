/** @file

  A cache store that keeps objects in memory.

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

#pragma once

#include "iocore/cache/Cache.h"

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

/** A CacheStore that keeps objects in memory, to check that the interface does not depend on the disk cache.

    It has no size limit, does not let readers join a writer, and its scan cannot update objects.
 */
class MemoryStore : public CacheStore
{
public:
  /// An alternate that is stored, or the body of an object without alternates. It does not change once stored.
  struct Item {
    ~Item() { metadata.destroy(); }

    CacheAlternate metadata;
    std::string    body;
  };

  bool    is_ready(CacheFragType frag_type) const override;
  Action *lookup(Continuation *cont, Object const &object) override;
  Action *open_read(Continuation *cont, Object const &object, CacheReadPolicy *policy) override;
  Action *open_write(Continuation *cont, Object const &object, int options, time_t pin_in_cache) override;
  Action *open_write(Continuation *cont, Object const &object, CacheAlternateWrite const &write, time_t pin_in_cache) override;
  Action *remove(Continuation *cont, Object const &object) override;
  Action *scan(Continuation *cont, std::string_view hostname, int KB_per_second) override;

  /// Store @a item, or remove the alternate that @a write updates if @a item is @c nullptr.
  void commit(CacheKey const &key, CacheAlternateWrite const *write, std::shared_ptr<Item> item);
  void end_write(CacheKey const &key);

private:
  struct Entry {
    std::vector<std::shared_ptr<Item>> items;
    int                                writers = 0;
  };

  struct KeyHash {
    size_t
    operator()(CacheKey const &key) const
    {
      return key.fold();
    }
  };

  using Items = std::vector<std::shared_ptr<Item>>;

  Items   _items_of(CacheKey const &key);
  Action *_open_write(Continuation *cont, CacheKey const &key, CacheAlternateWrite const *write);

  std::mutex                                   _mutex; ///< Guards _entries. It is not held when calling a client.
  std::unordered_map<CacheKey, Entry, KeyHash> _entries;
};
