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

using System.Collections.Generic;
using System.IO;
using System.Linq;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
using Python.Runtime;
using Xunit;

namespace Apache.Arrow.Tests
{
    /// <summary>
    /// Reads streams in which pyarrow extends a dictionary with a delta and then replaces it, which
    /// <see cref="ArrowStreamWriter"/> can't write.
    /// </summary>
    [Collection("PythonNet")]
    public class DictionaryReferencePythonTests
    {
        public DictionaryReferencePythonTests(PythonNetFixture pythonNet)
        {
            pythonNet.EnsureInitialized();
        }

        [SkippableFact]
        public void BatchesKeepTheirDictionariesThroughDeltasAndReplacements()
        {
            byte[] data = WriteStream();
            using var allocator = new PoisonMemoryAllocator();

            List<RecordBatch> batches = ReadAll(data, allocator);

            // The reader has combined the first dictionary with a delta, then replaced the result
            // and been disposed; each batch still has the dictionary it was read with.
            Assert.Equal(3, batches.Count);
            AssertBatch(batches[0], new[] { "a", "b" }, new[] { "a", "b", "a" });
            AssertBatch(batches[1], new[] { "a", "b", "c" }, new[] { "c", "b", "a" });
            AssertBatch(batches[2], new[] { "x", "y" }, new[] { "y", "x" });

            foreach (RecordBatch batch in batches)
            {
                batch.Dispose();
            }
        }

        [SkippableFact]
        public void CombinedAndReplacedDictionariesAreReleased()
        {
            byte[] data = WriteStream();
            var allocator = new TestMemoryAllocator();

            foreach (RecordBatch batch in ReadAll(data, allocator))
            {
                batch.Dispose();
            }

            // What remains are the bodies of the three dictionary messages, which nothing owns; as
            // before, only a finalizer can reclaim them, and TestMemoryAllocator's memory has none,
            // so the count is exact. The dictionary built by combining the first dictionary with
            // its delta has been released.
            Assert.Equal(3, allocator.Rented);
        }

        private static byte[] WriteStream()
        {
            using (Py.GIL())
            using (PyModule scope = Py.CreateScope())
            {
                scope.Exec(@"
import io
import pyarrow as pa

def batch(values, indices):
    array = pa.DictionaryArray.from_arrays(pa.array(indices, pa.int32()), pa.array(values, pa.string()))
    return pa.record_batch([array], names=['d'])

batches = [
    batch(['a', 'b'], [0, 1, 0]),
    batch(['a', 'b', 'c'], [2, 1, 0]),  # extends the previous dictionary, so it's written as a delta
    batch(['x', 'y'], [1, 0]),          # doesn't, so it replaces the dictionary
]
sink = io.BytesIO()
options = pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True)
with pa.ipc.new_stream(sink, batches[0].schema, options=options) as writer:
    for b in batches:
        writer.write_batch(b)
    stats = writer.stats
deltas = stats.num_dictionary_deltas
replacements = stats.num_replaced_dictionaries
data = sink.getvalue()
");
                Assert.Equal(1, scope.Get("deltas").As<int>());
                Assert.Equal(1, scope.Get("replacements").As<int>());
                return scope.Get("data").As<byte[]>();
            }
        }

        private static List<RecordBatch> ReadAll(byte[] data, MemoryAllocator allocator)
        {
            var batches = new List<RecordBatch>();
            using (var reader = new ArrowStreamReader(new MemoryStream(data), allocator))
            {
                RecordBatch batch;
                while ((batch = reader.ReadNextRecordBatch()) != null)
                {
                    batches.Add(batch);
                }
            }
            return batches;
        }

        private static void AssertBatch(RecordBatch batch, string[] dictionary, string[] values)
        {
            var column = (DictionaryArray)batch.Column(0);
            var strings = (StringArray)column.Dictionary;
            var indices = (Int32Array)column.Indices;
            Assert.Equal(dictionary, Enumerable.Range(0, strings.Length).Select(i => strings.GetString(i)));
            Assert.Equal(values, Enumerable.Range(0, indices.Length).Select(i => strings.GetString(indices.GetValue(i).Value)));
        }
    }
}
