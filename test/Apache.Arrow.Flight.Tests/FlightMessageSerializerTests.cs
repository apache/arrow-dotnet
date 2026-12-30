// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using System;
using System.Buffers.Binary;
using System.IO;
using Apache.Arrow.Tests;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Flight.Tests
{
    public class FlightMessageSerializerTests
    {
        [Fact]
        public void DataAfterTheSchema_DoesNotRaiseTheLimit()
        {
            byte[] buffer = SchemaNestingTests.SharedStructsWithDataAfterTheSchema();

            InvalidDataException ex = Assert.Throws<InvalidDataException>(() => FlightMessageSerializer.DecodeSchema(buffer));
            Assert.Contains(SchemaNestingTests.MoreThanFits, ex.Message);
        }

        [Fact]
        public void MalformedSchemaLength_OutOfRange()
        {
            byte[] buffer = ArrowSerializationHelpers.SerializeSchema(new Schema(
                [new Field("x", Int32Type.Default, nullable: true)],
                metadata: []));
            int bytesLeft = buffer.Length - 2 * sizeof(int); // after the continuation token and the length

            foreach (int length in new[] { int.MinValue, -2, 0, bytesLeft + 1, int.MaxValue })
            {
                BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(sizeof(int)), length);

                InvalidDataException ex = Assert.Throws<InvalidDataException>(() => FlightMessageSerializer.DecodeSchema(buffer));
                Assert.Contains($"Message length {length} is out of range, {bytesLeft} bytes are left", ex.Message);
            }
        }
    }
}
