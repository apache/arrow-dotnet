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
using System.IO;
using System.IO.Compression;
using System.Linq;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Tests
{
    /// <summary>
    /// A reader owns the dictionaries it reads, and each record batch holds its own reference to
    /// the dictionaries it uses, so batches and the reader can be disposed in any order. A
    /// dictionary's buffers are either decompressed into allocations of their own, or views of the
    /// dictionary message's body, which they hold references to.
    /// </summary>
    public class DictionaryReferenceTests
    {
        private const int Rows = 50;
        private const int Batches = 3;

        public enum Body
        {
            Uncompressed,
            Compressed,
            // Compressed, but no buffer gets smaller, so the writer stores them all uncompressed
            StoredUncompressed,
        }

        public static TheoryData<bool, Body> Formats()
        {
            var data = new TheoryData<bool, Body>();
            foreach (Body body in new[] { Body.Uncompressed, Body.Compressed, Body.StoredUncompressed })
            {
                data.Add(false, body);
                data.Add(true, body);
            }
            return data;
        }

        [Theory]
        [MemberData(nameof(Formats))]
        public void BatchesCanBeDisposedAsTheyAreRead(bool file, Body body)
        {
            byte[] data = Write(file, body);
            using var allocator = new PoisonMemoryAllocator();
            using ArrowStreamReader reader = CreateReader(data, file, body, allocator);

            for (int i = 0; i < Batches; i++)
            {
                using RecordBatch batch = reader.ReadNextRecordBatch();
                AssertValues(batch);
            }
        }

        [Theory]
        [MemberData(nameof(Formats))]
        public void BatchesCanBeDisposedOutOfOrder(bool file, Body body)
        {
            byte[] data = Write(file, body);
            using var allocator = new PoisonMemoryAllocator();
            using ArrowStreamReader reader = CreateReader(data, file, body, allocator);

            using RecordBatch first = reader.ReadNextRecordBatch();
            reader.ReadNextRecordBatch().Dispose();

            AssertValues(first);
        }

        [Theory]
        [MemberData(nameof(Formats))]
        public void BatchesCanOutliveTheReader(bool file, Body body)
        {
            byte[] data = Write(file, body);
            using var allocator = new PoisonMemoryAllocator();
            RecordBatch batch;
            using (ArrowStreamReader reader = CreateReader(data, file, body, allocator))
            {
                batch = reader.ReadNextRecordBatch();
            }

            AssertValues(batch);
            batch.Dispose();
        }

        [Theory]
        [MemberData(nameof(Formats))]
        public void DictionariesAreReleasedWithTheReaderAndTheirBatches(bool file, Body body)
        {
            byte[] data = Write(file, body);
            var allocator = new TestMemoryAllocator();
            ArrowStreamReader reader = CreateReader(data, file, body, allocator);
            RecordBatch[] batches = Enumerable.Range(0, Batches).Select(_ => reader.ReadNextRecordBatch()).ToArray();

            reader.Dispose();
            foreach (RecordBatch batch in batches.Take(Batches - 1))
            {
                batch.Dispose();
            }
            Assert.True(allocator.Rented > 0);
            AssertValues(batches[Batches - 1]);

            batches[Batches - 1].Dispose();

            // Everything has been released, including the dictionary message's body. TestMemoryAllocator's
            // memory has no finalizer, so this was done by disposal.
            Assert.Equal(0, allocator.Rented);
        }

        // DictionaryMemo directly, for cases ArrowStreamWriter can't write. DictionaryReferencePythonTests
        // reads deltas and replacements written by pyarrow.

        [Fact]
        public void ReplacingADictionaryReleasesTheMemosReference()
        {
            var allocator = new TestMemoryAllocator();
            var memo = new DictionaryMemo();
            StringArray first = Strings(allocator, "a", "b");
            int firstAllocations = allocator.Rented;
            memo.ReplaceOwnedDictionary(0, first);
            ArrayData batchReference = first.Data.Retain();

            StringArray second = Strings(allocator, "c");
            int bothAllocations = allocator.Rented;
            memo.ReplaceOwnedDictionary(0, second);

            // The batch's reference keeps the replaced dictionary until it is released
            Assert.Same(second, memo.GetDictionary(0));
            Assert.Equal(bothAllocations, allocator.Rented);
            Assert.Equal("b", new StringArray(batchReference).GetString(1));

            batchReference.Dispose();
            Assert.Equal(bothAllocations - firstAllocations, allocator.Rented);

            memo.DisposeOwnedDictionaries();
            Assert.Equal(0, allocator.Rented);
        }

        [Fact]
        public void ADeltaIsCombinedAndBothPartsAreReleased()
        {
            var allocator = new TestMemoryAllocator();
            var memo = new DictionaryMemo();
            StringArray first = Strings(allocator, "a", "b");
            memo.ReplaceOwnedDictionary(0, first);
            ArrayData batchReference = first.Data.Retain();

            memo.AddOwnedDeltaDictionary(0, Strings(allocator, "c"), allocator);

            var combined = (StringArray)memo.GetDictionary(0);
            Assert.Equal(new[] { "a", "b", "c" }, Enumerable.Range(0, combined.Length).Select(i => combined.GetString(i)));
            Assert.Equal("b", new StringArray(batchReference).GetString(1));

            batchReference.Dispose();
            memo.DisposeOwnedDictionaries();
            Assert.Equal(0, allocator.Rented);
        }

        [Fact]
        public void ADeltaThatCantBeCombinedIsReleasedAndTheDictionaryKept()
        {
            var allocator = new TestMemoryAllocator();
            var memo = new DictionaryMemo();
            StringArray first = Strings(allocator, "a", "b");
            int firstAllocations = allocator.Rented;
            memo.ReplaceOwnedDictionary(0, first);
            Int32Array delta = new Int32Array.Builder().Append(1).Build(allocator);

            Assert.ThrowsAny<Exception>(() => memo.AddOwnedDeltaDictionary(0, delta, allocator));

            Assert.Same(first, memo.GetDictionary(0));
            Assert.Equal("b", first.GetString(1));
            Assert.Equal(firstAllocations, allocator.Rented);

            memo.DisposeOwnedDictionaries();
            Assert.Equal(0, allocator.Rented);
        }

        private static StringArray Strings(MemoryAllocator allocator, params string[] values) =>
            new StringArray.Builder().AppendRange(values).Build(allocator);

        private static string Value(int i) => "dictionary value " + i;

        private static void AssertValues(RecordBatch batch)
        {
            var column = (DictionaryArray)batch.Column(0);
            var dictionary = (StringArray)column.Dictionary;
            var indices = (Int32Array)column.Indices;
            Assert.Equal(Rows, column.Length);
            for (int i = 0; i < Rows; i++)
            {
                Assert.Equal(Value(i % 10), dictionary.GetString(indices.GetValue(i).Value));
            }
        }

        private static byte[] Write(bool file, Body body)
        {
            var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
            var schema = new Schema.Builder().Field(f => f.Name("d").DataType(type).Nullable(false)).Build();
            using StringArray dictionary = new StringArray.Builder()
                .AppendRange(Enumerable.Range(0, 10).Select(Value)).Build();
            using Int32Array indices = new Int32Array.Builder()
                .AppendRange(Enumerable.Range(0, Rows).Select(i => i % 10)).Build();
            var batch = new RecordBatch(schema, new IArrowArray[] { new DictionaryArray(type, indices, dictionary) }, Rows);

            // The factory compresses with Deflate whatever codec type is requested; the type only
            // has to be one that the writer marks as compressed.
            var options = body == Body.Uncompressed
                ? new IpcOptions()
                : new IpcOptions { CompressionCodec = CompressionCodecType.Zstd, CompressionCodecFactory = Codecs(body) };
            var stream = new MemoryStream();
            using (ArrowStreamWriter writer = file
                ? new ArrowFileWriter(stream, schema, leaveOpen: true, options)
                : new ArrowStreamWriter(stream, schema, leaveOpen: true, options))
            {
                for (int i = 0; i < Batches; i++)
                {
                    writer.WriteRecordBatch(batch);
                }
                writer.WriteEnd();
            }
            return stream.ToArray();
        }

        private static ArrowStreamReader CreateReader(byte[] data, bool file, Body body, MemoryAllocator allocator)
        {
            var stream = new MemoryStream(data);
            return file
                ? new ArrowFileReader(stream, allocator, Codecs(body), leaveOpen: false)
                : new ArrowStreamReader(stream, allocator, Codecs(body), leaveOpen: false);
        }

        private static DeflateCodecFactory Codecs(Body body) =>
            new DeflateCodecFactory { Incompressible = body == Body.StoredUncompressed };

        /// <summary>
        /// Compresses with Deflate, whatever codec type is requested. When incompressible, its
        /// output is always larger than its input, so the writer stores buffers uncompressed and
        /// the reader never decompresses one.
        /// </summary>
        internal sealed class DeflateCodecFactory : ICompressionCodecFactory
        {
            public bool Incompressible { get; set; }

            public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType) => new DeflateCodec(Incompressible);

            public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType, int? compressionLevel) => new DeflateCodec(Incompressible);

            private sealed class DeflateCodec : ICompressionCodec
            {
                private readonly bool _incompressible;

                public DeflateCodec(bool incompressible)
                {
                    _incompressible = incompressible;
                }

                public void Compress(ReadOnlyMemory<byte> source, Stream destination)
                {
                    if (_incompressible)
                    {
                        destination.Write(new byte[source.Length + 1], 0, source.Length + 1);
                        return;
                    }

                    using var deflate = new DeflateStream(destination, CompressionLevel.Fastest, leaveOpen: true);
                    deflate.Write(source.ToArray(), 0, source.Length);
                }

                public int Decompress(ReadOnlyMemory<byte> source, Memory<byte> destination)
                {
                    if (_incompressible)
                    {
                        // Empty buffers are still passed here, with an uncompressed length of zero
                        if (!destination.IsEmpty)
                        {
                            throw new InvalidOperationException("Nothing was compressed, so nothing should be decompressed.");
                        }
                        return 0;
                    }

                    using var deflate = new DeflateStream(new MemoryStream(source.ToArray()), CompressionMode.Decompress);
                    byte[] output = new byte[destination.Length];
                    int total = 0;
                    int read;
                    while (total < output.Length && (read = deflate.Read(output, total, output.Length - total)) > 0)
                    {
                        total += read;
                    }
                    if (deflate.ReadByte() != -1)
                    {
                        throw new InvalidDataException("The decompressed data is larger than the destination.");
                    }
                    output.AsSpan(0, total).CopyTo(destination.Span);
                    return total;
                }

                public void Dispose()
                {
                }
            }
        }
    }
}
