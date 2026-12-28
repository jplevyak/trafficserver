/** @file

  Unit tests for AggregateWriteBuffer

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
#include "../AggregateWriteBuffer.h"

#include <cstring>
#include <string>

int  cache_vols           = 1;
bool reuse_existing_cache = false;

namespace
{
constexpr int DATA_SIZE = 100;

/// A document whose data is all @a fill.
Ptr<IOBufferData>
make_document(char fill)
{
  Ptr<IOBufferData> data = make_ptr(new_IOBufferData(BUFFER_SIZE_INDEX_1K));
  Doc              *doc  = new (data->data()) Doc{};
  doc->magic             = DOC_MAGIC;
  doc->len               = sizeof(Doc) + DATA_SIZE;
  std::memset(data->data() + sizeof(Doc), fill, DATA_SIZE);
  return data;
}
} // end anonymous namespace

// This is a regression test for a bug caught in review. The traffic_server regression
// suite did not catch it. Issues related to this would manifest only after
// the cache wraps around, because add() is only used by evacuators.
TEST_CASE("Given 10 bytes are pending to the buffer, "
          "when we add a document with an approximate size of 10, "
          "then there should be 0 bytes pending.")
{
  AggregateWriteBuffer write_buffer;
  write_buffer.add_bytes_pending_aggregation(10);
  write_buffer.add(make_document('a'), 10);
  CHECK(0 == write_buffer.get_bytes_pending_aggregation());
}

TEST_CASE("Given 10 bytes are pending to the buffer, "
          "when we emplace a document with an approximate size of 10, "
          "then there should be 0 bytes pending.")
{
  AggregateWriteBuffer write_buffer;
  write_buffer.add_bytes_pending_aggregation(10);
  write_buffer.emplace(10);
  CHECK(0 == write_buffer.get_bytes_pending_aggregation());
}

TEST_CASE("A document can be read from the buffer before and after it is copied there")
{
  constexpr int        SPACE = 1024;
  AggregateWriteBuffer write_buffer;
  auto const           first  = write_buffer.add(make_document('a'), SPACE);
  auto const           second = write_buffer.add(make_document('b'), SPACE);
  auto const           read   = [&](int position) {
    char found[SPACE] = {};
    write_buffer.copy_from(found, position, SPACE);
    CHECK(reinterpret_cast<Doc const *>(found)->magic == DOC_MAGIC);
    return std::string{found + sizeof(Doc), DATA_SIZE};
  };
  std::string const a(DATA_SIZE, 'a');
  std::string const b(DATA_SIZE, 'b');

  CHECK(read(0) == a);
  CHECK(read(SPACE) == b);
  CHECK(write_buffer.get_buffer()[sizeof(Doc)] == 0);

  second.copy();
  CHECK(read(0) == a);
  CHECK(read(SPACE) == b);
  CHECK(std::string(write_buffer.get_buffer() + SPACE + sizeof(Doc), DATA_SIZE) == b);

  first.copy();
  CHECK(std::string(write_buffer.get_buffer() + sizeof(Doc), DATA_SIZE) == a);

  // What is there next is not what was moved.
  write_buffer.reset_buffer_pos();
  Doc *next   = write_buffer.emplace(SPACE);
  *next       = Doc{};
  next->magic = DOC_MAGIC;
  std::memset(write_buffer.get_buffer() + sizeof(Doc), 'c', DATA_SIZE);
  CHECK(read(0) == std::string(DATA_SIZE, 'c'));
}
