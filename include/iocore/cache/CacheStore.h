/** @file

  The interface to a storage layer for cached objects.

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

#include "iocore/cache/CacheAlternate.h"
#include "iocore/cache/CacheDefs.h"
#include "iocore/cache/CacheReadPolicy.h"

#include <cstdint>
#include <ctime>
#include <string_view>

class Action;
class Continuation;
struct CacheHostRecord;

/// How a write changes the alternates of an object.
struct CacheAlternateWrite {
  enum class Mode {
    ADD,            ///< Add an alternate. Fail if the object is being written.
    ADD_CONCURRENT, ///< Add an alternate, even while others are writing theirs.
    UPDATE,         ///< Replace an alternate, or its metadata only if no body is written, or remove it if neither is set.
  };

  Mode     mode = Mode::ADD;
  CacheKey update_key;      ///< The key of the alternate to update.
  int64_t  update_size = 0; ///< The length of the body of the alternate to update.

  static CacheAlternateWrite
  add(bool is_concurrent = false)
  {
    return {is_concurrent ? Mode::ADD_CONCURRENT : Mode::ADD, {}, 0};
  }

  static CacheAlternateWrite
  update(CacheAlternate const &alternate)
  {
    return {Mode::UPDATE, alternate.object_key(), alternate.object_size()};
  }
};

/** A storage layer for cached objects.

    An object is a body, or for a fragment type with a CacheAlternateCodec, one or more alternates that each have metadata
    and a body. The store keeps the alternates of an object together, and changes to one alternate must not lose another.

    An operation reports its result by calling the continuation, whose lock the caller holds, with one of the @c CACHE_EVENT_
    events. It can do that before it returns, and then returns @c ACTION_RESULT_DONE. Otherwise it returns an Action the
    caller can cancel until it is called. The data of an open event is a CacheVConnection, and of a failure a negative
    @c ECACHE_ error code.

    The caller owns the VConnection. A write is kept only if it is closed without an error after all of its body was
    written. Readers of an alternate that is updated or removed go on reading what they opened.
 */
class CacheStore
{
public:
  /// Names an object. It is used only during the call it is passed to.
  struct Object {
    CacheKey               key;
    CacheFragType          frag_type = CACHE_FRAG_TYPE_NONE;
    std::string_view       hostname;             ///< For stores that place objects by host.
    CacheHostRecord const *volume_rec = nullptr; ///< The volumes to use in place of those for the host, if any.
  };

  virtual ~CacheStore() = default;

  /// Whether objects of @a frag_type can be stored now. Operations fail when they cannot.
  virtual bool is_ready(CacheFragType frag_type) const = 0;

  /// Find out if an object is stored, without choosing an alternate.
  virtual Action *lookup(Continuation *cont, Object const &object) = 0;

  /** Read an object.

      @param[in] cont Called with @c CACHE_EVENT_OPEN_READ or @c CACHE_EVENT_OPEN_READ_FAILED.
        Before that it may be called with @c CACHE_EVENT_OPEN_READ_RWW, if the read waits for a writer.
      @param[in] object What to read.
      @param[in] policy How to read it, or @c nullptr to read the first alternate.
   */
  virtual Action *open_read(Continuation *cont, Object const &object, CacheReadPolicy *policy) = 0;

  /** Write an object that has no alternates, in place of any stored before.

      @param[in] cont Called with @c CACHE_EVENT_OPEN_WRITE or @c CACHE_EVENT_OPEN_WRITE_FAILED.
      @param[in] object What to write.
      @param[in] options The @c CACHE_WRITE_OPT_ flags.
      @param[in] pin_in_cache How long to keep the object from being evicted, in seconds.
   */
  virtual Action *open_write(Continuation *cont, Object const &object, int options, time_t pin_in_cache) = 0;

  /** Write an alternate of an object. The writer sets the metadata with CacheVConnection::set_alternate().

      @param[in] cont Called with @c CACHE_EVENT_OPEN_WRITE or @c CACHE_EVENT_OPEN_WRITE_FAILED.
      @param[in] object What to write.
      @param[in] write What to do to the alternates.
      @param[in] pin_in_cache How long to keep the object from being evicted, in seconds.
   */
  virtual Action *open_write(Continuation *cont, Object const &object, CacheAlternateWrite const &write, time_t pin_in_cache) = 0;

  /** Remove an object with all of its alternates.

      @param[in] cont Called with @c CACHE_EVENT_REMOVE or @c CACHE_EVENT_REMOVE_FAILED, or @c nullptr.
      @param[in] object What to remove.
   */
  virtual Action *remove(Continuation *cont, Object const &object) = 0;

  /** Offer each stored alternate to the caller, which can remove or update it.

      @param[in] cont Called with @c CACHE_EVENT_SCAN_OBJECT for each, and returns a @c CACHE_SCAN_RESULT_ code.
      @param[in] hostname Limits the scan to the storage for this host, unless it is empty.
      @param[in] KB_per_second The most storage to read in a second, in KB.
   */
  virtual Action *scan(Continuation *cont, std::string_view hostname, int KB_per_second) = 0;
};
