/** @file

  How a client wants a cached object to be read.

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

#include <span>
#include <string>

/** The decisions a read leaves to the client that started it.

    The cache calls this from the thread that runs the read, and may until the read's VConnection is closed or, before
    there is one, its Action is cancelled, so it must outlive both.
 */
class CacheReadPolicy
{
public:
  virtual ~CacheReadPolicy() = default;

  /** Choose which alternate to read.

      The alternates may be shared with other readers, so this must not change them.

      @return The index of the alternate, or -1 if none will do.
   */
  virtual int select(std::span<CacheAlternate const> alternates) = 0;

  /** Whether select() can run code that takes long or takes locks, such as a plugin.

      If so the cache does not call select() with a lock held. That can mean it has to copy the alternates.
   */
  virtual bool can_select_block() const = 0;

  /// @name Reading an object while it is written
  /// @{
  virtual bool is_read_while_writer_enabled() const  = 0;
  virtual int  read_while_writer_max_retries() const = 0;
  virtual int  read_while_writer_retry_delay() const = 0; ///< In milliseconds.
  /// @}

  /// What is being read, for logs.
  virtual std::string describe() const = 0;
};
