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

using System.IO;
using System.Text.Json;
using Apache.Arrow.Operations.VariantJson;
using Xunit;

namespace Apache.Arrow.Operations.Tests
{
    public class VariantJsonValidationTests
    {
        // Metadata: version 1, 1-byte offsets, dictionary ["a", "b"].
        private static readonly byte[] s_metadata = { 0x01, 0x02, 0x00, 0x01, 0x02, (byte)'a', (byte)'b' };

        // VariantValidator.DefaultMaxDepth, which this assembly can't see
        private const int MaxDepth = 128;

        [Fact]
        public void ArraysNestedToTheLimit_AreWritten()
        {
            string json = VariantJsonWriter.ToJson(s_metadata, NestedArrays(MaxDepth));

            Assert.Equal(new string('[', MaxDepth) + "null" + new string(']', MaxDepth), json);
        }

        [Theory]
        [InlineData(MaxDepth + 1)]
        [InlineData(100_000)]
        public void ArraysNestedPastTheLimit_AreRejectedBeforeWriting(int depth)
        {
            byte[] value = NestedArrays(depth);

            Assert.Throws<InvalidDataException>(() => VariantJsonWriter.ToJson(s_metadata, value));

            using MemoryStream stream = new MemoryStream();
            using (Utf8JsonWriter writer = new Utf8JsonWriter(stream))
            {
                Assert.Throws<InvalidDataException>(() => VariantJsonWriter.WriteTo(writer, s_metadata, value));
            }
            Assert.Equal(0, stream.Length);
        }

        [Fact]
        public void FieldsSharingAValue_AreRejected()
        {
            byte[] value =
            {
                0x02, 2, 0, 1,     // object, 1-byte ids and offsets (the same in every release), fields a and b
                0, 0, 2,           // both start at 0
                0x05, (byte)'x',
            };

            Assert.Throws<InvalidDataException>(() => VariantJsonWriter.ToJson(s_metadata, value));
        }

        // Each level: [array, 4-byte offsets][1 element][0][length of child][child]
        private static byte[] NestedArrays(int depth)
        {
            const int perLevel = 10;
            byte[] buffer = new byte[depth * perLevel + 1];
            buffer[buffer.Length - 1] = 0x00; // null
            for (int i = depth - 1; i >= 0; i--)
            {
                int p = i * perLevel;
                int childLength = buffer.Length - (p + perLevel);
                buffer[p] = 0x0F;
                buffer[p + 1] = 1;
                buffer[p + 6] = (byte)childLength;
                buffer[p + 7] = (byte)(childLength >> 8);
                buffer[p + 8] = (byte)(childLength >> 16);
                buffer[p + 9] = (byte)(childLength >> 24);
            }
            return buffer;
        }
    }
}
