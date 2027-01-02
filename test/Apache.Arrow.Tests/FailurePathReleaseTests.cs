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
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Tests
{
    /// <summary>
    /// Memory that Arrow allocates must be released when an operation fails partway through, not
    /// left for a finalizer. Each test checks that nothing is still allocated straight after the
    /// failure, before any garbage collection could hide a leak.
    /// </summary>
    public class FailurePathReleaseTests
    {
        // Concatenation

        [Fact]
        public void ConcatenatingFixedWidthReleasesValidityWhenValuesFail()
        {
            using Int32Array valid = new Int32Array.Builder().Append(1).AppendNull().Append(3).Build();
            ArrayData malformed = MalformedInt32(length: 10);
            var allocator = new TestMemoryAllocator(captureStackTraces: true);

            Assert.ThrowsAny<Exception>(() => ArrayDataConcatenator.Concatenate(new[] { valid.Data, malformed }, allocator));

            allocator.AssertNoOutstandingAllocations();
        }

        [Fact]
        public void ConcatenatingStringsReleasesBuiltBuffersWhenDataFails()
        {
            using StringArray valid = new StringArray.Builder().Append("a").AppendNull().Append("bc").Build();
            // Offsets claim 30 bytes of data, but the data buffer has only 3
            var offsets = new ArrowBuffer.Builder<int>().AppendRange(new[] { 0, 10, 20, 30 }).Build();
            var malformed = new ArrayData(StringType.Default, 3, 0, 0,
                new[] { ArrowBuffer.Empty, offsets, new ArrowBuffer(new byte[] { 1, 2, 3 }) });
            var allocator = new TestMemoryAllocator(captureStackTraces: true);

            Assert.ThrowsAny<Exception>(() => ArrayDataConcatenator.Concatenate(new[] { valid.Data, malformed }, allocator));

            allocator.AssertNoOutstandingAllocations();
        }

        [Fact]
        public void ConcatenatingStructsReleasesSiblingsWhenAChildFails()
        {
            var type = new StructType(new[]
            {
                new Field("x", Int32Type.Default, true),
                new Field("y", Int32Type.Default, true),
            });
            using Int32Array x1 = new Int32Array.Builder().Append(1).AppendNull().Build();
            using Int32Array y1 = new Int32Array.Builder().Append(2).Append(3).Build();
            using Int32Array x2 = new Int32Array.Builder().AppendNull().Append(4).Build();
            var first = new ArrayData(type, 2, 0, 0, new[] { ArrowBuffer.Empty }, new[] { x1.Data, y1.Data });
            var second = new ArrayData(type, 2, 0, 0, new[] { ArrowBuffer.Empty }, new[] { x2.Data, MalformedInt32(length: 2) });
            var allocator = new TestMemoryAllocator(captureStackTraces: true);

            Assert.ThrowsAny<Exception>(() => ArrayDataConcatenator.Concatenate(new[] { first, second }, allocator));

            allocator.AssertNoOutstandingAllocations();
            // The inputs are untouched
            Assert.Equal(new int?[] { 1, null }, x1.ToList(includeNulls: true));
        }

        [Fact]
        public void ConcatenatingDictionariesReleasesTheCombinedDictionaryWhenIndicesFail()
        {
            var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
            using StringArray dictionary1 = new StringArray.Builder().Append("a").Append("b").Build();
            using StringArray dictionary2 = new StringArray.Builder().Append("c").AppendNull().Build();
            using Int32Array indices = new Int32Array.Builder().Append(0).AppendNull().Append(1).Build();
            var valid = new ArrayData(type, 3, 1, 0, indices.Data.Buffers, null, dictionary1.Data);
            // Its indices buffer is too short for its length, so shifting the indices fails
            var malformed = new ArrayData(type, 3, 0, 0,
                new[] { ArrowBuffer.Empty, new ArrowBuffer(new byte[4]) }, null, dictionary2.Data);
            var allocator = new TestMemoryAllocator(captureStackTraces: true);

            Assert.ThrowsAny<Exception>(() => ArrayDataConcatenator.Concatenate(new[] { valid, malformed }, allocator));

            allocator.AssertNoOutstandingAllocations();
        }

        [Fact]
        public void ConcatenatingASharedDictionaryKeepsItWhenIndicesFail()
        {
            var allocator = new TestMemoryAllocator(captureStackTraces: true);
            var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
            using StringArray dictionary = new StringArray.Builder().Append("a").Append("b").Build(allocator);
            int dictionaryAllocations = allocator.Rented;
            using Int32Array indices = new Int32Array.Builder().Append(0).AppendNull().Append(1).Build();
            var valid = new ArrayData(type, 3, 1, 0, indices.Data.Buffers, null, dictionary.Data);
            // It shares the dictionary, so the result keeps a reference to it; its indices buffer is
            // too short for its length, so shifting the indices fails after that.
            var malformed = new ArrayData(type, 3, 0, 0,
                new[] { ArrowBuffer.Empty, new ArrowBuffer(new byte[4]) }, null, dictionary.Data);

            Assert.ThrowsAny<Exception>(() => ArrayDataConcatenator.Concatenate(new[] { valid, malformed }, allocator));

            // The result's reference to the dictionary is released, and the input's is not
            Assert.Equal(dictionaryAllocations, allocator.Rented);
            Assert.Equal("b", dictionary.GetString(1));

            dictionary.Dispose();
            allocator.AssertNoOutstandingAllocations();
        }

        [Fact]
        public void SuccessfulConcatenationKeepsItsBuffers()
        {
            using Int32Array first = new Int32Array.Builder().Append(1).AppendNull().Build();
            using Int32Array second = new Int32Array.Builder().Append(3).Build();
            var allocator = new TestMemoryAllocator(captureStackTraces: true);

            ArrayData result = ArrayDataConcatenator.Concatenate(new[] { first.Data, second.Data }, allocator);

            Assert.True(allocator.Rented > 0);
            Assert.Equal(new int?[] { 1, null, 3 }, new Int32Array(result).ToList(includeNulls: true));
            result.Dispose();
            allocator.AssertNoOutstandingAllocations();
        }

        // Reading

        public static TheoryData<int, bool> DecompressionFailures()
        {
            // The writer compresses every buffer, including the empty validity buffers, so the
            // reader decompresses ten: the validity and values of "a"; the validity of "s"; the
            // validity and values of its children "x" and "y"; and the validity, offsets and data
            // of "t". Fail on each, so that every combination of earlier fields, earlier siblings,
            // and buffers of the same field has been read when it fails.
            var data = new TheoryData<int, bool>();
            foreach (int failOn in Enumerable.Range(1, 10))
            {
                data.Add(failOn, false);
                data.Add(failOn, true);
            }
            return data;
        }

        [Theory]
        [MemberData(nameof(DecompressionFailures))]
        public async Task ReadingReleasesEverythingWhenDecompressionFails(int failOnCall, bool async)
        {
            byte[] stream = WriteBatch(compress: true);
            var allocator = new TestMemoryAllocator(captureStackTraces: true);
            var codecs = new DeflateCodecFactory { FailOnDecompressCall = failOnCall };

            using (var reader = new ArrowStreamReader(new MemoryStream(stream), allocator, codecs, leaveOpen: false))
            {
                await Assert.ThrowsAsync<InvalidDataException>(() => ReadAsync(reader, async));
            }

            Assert.Equal(failOnCall, codecs.DecompressCalls);
            allocator.AssertNoOutstandingAllocations();
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABatchThatFailsAfterItsDictionaryColumnReleasesItsDictionaryReference(bool async)
        {
            byte[] stream = WriteDictionaryBatches();

            // Fail on the first batch's last decompression, which is in "a", after "d" and its
            // reference to the dictionary have been read.
            int failOnCall;
            var counter = new DeflateCodecFactory();
            using (var reader = new ArrowStreamReader(new MemoryStream(stream), new TestMemoryAllocator(), counter, leaveOpen: false))
            using (reader.ReadNextRecordBatch())
            {
                failOnCall = counter.DecompressCalls;
            }

            var allocator = new TestMemoryAllocator(captureStackTraces: true);
            var codecs = new DeflateCodecFactory { FailOnDecompressCall = failOnCall };

            using (var reader = new ArrowStreamReader(new MemoryStream(stream), allocator, codecs, leaveOpen: false))
            {
                await Assert.ThrowsAsync<InvalidDataException>(() => ReadAsync(reader, async));
                Assert.Equal(failOnCall, codecs.DecompressCalls);

                using RecordBatch batch = await ReadAsync(reader, async);
                var column = (DictionaryArray)batch.Column(0);
                var dictionary = (StringArray)column.Dictionary;
                var indices = (Int32Array)column.Indices;
                Assert.Equal(
                    Enumerable.Range(0, Rows).Select(i => "value " + (i % 7)),
                    Enumerable.Range(0, Rows).Select(i => dictionary.GetString(indices.GetValue(i).Value)));
            }

            // Everything has been released, including the dictionary, the failed batch's reference
            // to it, and the dictionary message's body.
            allocator.AssertNoOutstandingAllocations();
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReadingReleasesTheBodyOfATruncatedStream(bool async)
        {
            byte[] stream = WriteBatch(compress: false);
            byte[] truncated = stream.Take(stream.Length - 24).ToArray();
            var allocator = new TestMemoryAllocator(captureStackTraces: true);

            using (var reader = new ArrowStreamReader(new MemoryStream(truncated), allocator))
            {
                await Assert.ThrowsAnyAsync<Exception>(() => ReadAsync(reader, async));
            }

            allocator.AssertNoOutstandingAllocations();
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task SuccessfulReadsKeepTheirBuffers(bool async)
        {
            byte[] stream = WriteBatch(compress: true);
            var allocator = new TestMemoryAllocator(captureStackTraces: true);

            using (var reader = new ArrowStreamReader(new MemoryStream(stream), allocator, new DeflateCodecFactory(), leaveOpen: false))
            {
                RecordBatch batch = await ReadAsync(reader, async);
                Assert.True(allocator.Rented > 0);
                Assert.Equal(Enumerable.Range(0, Rows).Select(i => (int?)(i % 7)), ((Int32Array)batch.Column(0)).ToList());
                batch.Dispose();
            }

            allocator.AssertNoOutstandingAllocations();
        }

        // Writing

        public static TheoryData<int, bool> WriteFailures()
        {
            // Fail at several points: while writing the batch's metadata, its first buffer, and
            // its last bytes.
            var data = new TheoryData<int, bool>();
            foreach (int bytesBeforeEnd in new[] { 1, 64, 512 })
            {
                data.Add(bytesBeforeEnd, false);
                data.Add(bytesBeforeEnd, true);
            }
            return data;
        }

        public static TheoryData<int, bool> CompressionFailures()
        {
            // The writer compresses five non-empty buffers: the values of "a", "x" and "y", and the
            // offsets and data of "t". The offsets of "t" are rewritten into a temporary buffer,
            // because "t" is sliced.
            var data = new TheoryData<int, bool>();
            foreach (int failOn in Enumerable.Range(1, 5))
            {
                data.Add(failOn, false);
                data.Add(failOn, true);
            }
            return data;
        }

        [Theory]
        [MemberData(nameof(CompressionFailures))]
        public async Task WritingReleasesTemporaryBuffersWhenCompressionFails(int failOnCall, bool async)
        {
            var allocator = new TestMemoryAllocator(captureStackTraces: true);
            var codecs = new DeflateCodecFactory { FailOnCompressCall = failOnCall };
            var options = new IpcOptions { CompressionCodec = CompressionCodecType.Zstd, CompressionCodecFactory = codecs };

            using (RecordBatch batch = CreateBatch())
            using (var writer = new ArrowStreamWriter(new MemoryStream(), batch.Schema, leaveOpen: false, options, allocator))
            {
                await Assert.ThrowsAsync<InvalidDataException>(async () =>
                {
                    if (async)
                    {
                        await writer.WriteRecordBatchAsync(batch);
                    }
                    else
                    {
                        writer.WriteRecordBatch(batch);
                    }
                });
            }

            Assert.Equal(failOnCall, codecs.CompressCalls);
            allocator.AssertNoOutstandingAllocations();
        }

        [Theory]
        [MemberData(nameof(WriteFailures))]
        public async Task WritingReleasesTemporaryBuffersWhenTheStreamFails(int bytesBeforeEnd, bool async)
        {
            int fullLength = WriteBatch(compress: true).Length;
            var allocator = new TestMemoryAllocator(captureStackTraces: true);
            var stream = new FailingStream(failAtLength: fullLength - bytesBeforeEnd);

            using (RecordBatch batch = CreateBatch())
            using (var writer = new ArrowStreamWriter(stream, batch.Schema, leaveOpen: false, CompressedOptions(), allocator))
            {
                await Assert.ThrowsAsync<IOException>(async () =>
                {
                    if (async)
                    {
                        await writer.WriteRecordBatchAsync(batch);
                        await writer.WriteEndAsync();
                    }
                    else
                    {
                        writer.WriteRecordBatch(batch);
                        writer.WriteEnd();
                    }
                });
            }

            allocator.AssertNoOutstandingAllocations();
        }

        private const int Rows = 1000;

        private static ArrayData MalformedInt32(int length) =>
            // Too short for its length, so copying its values fails
            new ArrayData(Int32Type.Default, length, 0, 0, new[] { ArrowBuffer.Empty, new ArrowBuffer(new byte[4]) });

        /// <summary>
        /// A batch with an Int32 column "a", a struct column "s" with Int32 children "x" and "y",
        /// and a sliced string column "t", whose offsets the writer has to rewrite into a temporary
        /// buffer. No column has nulls, so the only compressed buffers before "t" are the values of
        /// "a", "x" and "y".
        /// </summary>
        private static RecordBatch CreateBatch()
        {
            Int32Array Column(int multiplier) => new Int32Array.Builder()
                .AppendRange(Enumerable.Range(0, Rows).Select(i => i * multiplier % 7)).Build();

            Int32Array a = Column(1);
            Int32Array x = Column(2);
            Int32Array y = Column(3);
            var structType = new StructType(new[]
            {
                new Field("x", Int32Type.Default, false),
                new Field("y", Int32Type.Default, false),
            });
            var s = new StructArray(structType, Rows, new IArrowArray[] { x, y }, ArrowBuffer.Empty, 0);

            StringArray allStrings = new StringArray.Builder()
                .AppendRange(Enumerable.Range(0, Rows + 1).Select(i => "value " + (i % 7))).Build();
            var t = (StringArray)allStrings.Slice(1, Rows);

            var schema = new Schema.Builder()
                .Field(f => f.Name("a").DataType(Int32Type.Default).Nullable(false))
                .Field(f => f.Name("s").DataType(structType).Nullable(false))
                .Field(f => f.Name("t").DataType(StringType.Default).Nullable(false))
                .Build();
            return new RecordBatch(schema, new IArrowArray[] { a, s, t }, Rows);
        }

        private static IpcOptions CompressedOptions() => new IpcOptions
        {
            CompressionCodec = CompressionCodecType.Zstd,
            CompressionCodecFactory = new DeflateCodecFactory(),
        };

        private static byte[] WriteBatch(bool compress)
        {
            var stream = new MemoryStream();
            using (RecordBatch batch = CreateBatch())
            using (var writer = new ArrowStreamWriter(stream, batch.Schema, leaveOpen: true, compress ? CompressedOptions() : new IpcOptions()))
            {
                writer.WriteRecordBatch(batch);
                writer.WriteEnd();
            }
            return stream.ToArray();
        }

        /// <summary>
        /// Two compressed batches, each with a dictionary-encoded string column "d" followed by an
        /// Int32 column "a", sharing one dictionary.
        /// </summary>
        private static byte[] WriteDictionaryBatches()
        {
            var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
            var schema = new Schema.Builder()
                .Field(f => f.Name("d").DataType(type).Nullable(false))
                .Field(f => f.Name("a").DataType(Int32Type.Default).Nullable(false))
                .Build();
            using StringArray dictionary = new StringArray.Builder()
                .AppendRange(Enumerable.Range(0, 7).Select(i => "value " + i)).Build();
            using Int32Array indices = new Int32Array.Builder()
                .AppendRange(Enumerable.Range(0, Rows).Select(i => i % 7)).Build();
            using Int32Array a = new Int32Array.Builder().AppendRange(Enumerable.Range(0, Rows)).Build();
            var batch = new RecordBatch(schema, new IArrowArray[] { new DictionaryArray(type, indices, dictionary), a }, Rows);

            var stream = new MemoryStream();
            using (var writer = new ArrowStreamWriter(stream, schema, leaveOpen: true, CompressedOptions()))
            {
                writer.WriteRecordBatch(batch);
                writer.WriteRecordBatch(batch);
                writer.WriteEnd();
            }
            return stream.ToArray();
        }

        private static async Task<RecordBatch> ReadAsync(ArrowStreamReader reader, bool async) =>
            async ? await reader.ReadNextRecordBatchAsync() : reader.ReadNextRecordBatch();

        /// <summary>
        /// Compresses with Deflate, ignoring the codec type, and can fail on a chosen compression or
        /// decompression.
        /// </summary>
        private sealed class DeflateCodecFactory : ICompressionCodecFactory
        {
            private int _compressCalls;
            private int _decompressCalls;

            public int FailOnCompressCall { get; set; }

            public int FailOnDecompressCall { get; set; }

            public int CompressCalls => Volatile.Read(ref _compressCalls);

            public int DecompressCalls => Volatile.Read(ref _decompressCalls);

            public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType) => new DeflateCodec(this);

            public ICompressionCodec CreateCodec(CompressionCodecType compressionCodecType, int? compressionLevel) =>
                CreateCodec(compressionCodecType);

            private sealed class DeflateCodec : ICompressionCodec
            {
                private readonly DeflateCodecFactory _factory;

                public DeflateCodec(DeflateCodecFactory factory)
                {
                    _factory = factory;
                }

                public void Compress(ReadOnlyMemory<byte> source, Stream destination)
                {
                    if (Interlocked.Increment(ref _factory._compressCalls) == _factory.FailOnCompressCall)
                    {
                        throw new InvalidDataException("Simulated compression failure");
                    }

                    using var deflate = new DeflateStream(destination, CompressionLevel.Fastest, leaveOpen: true);
                    deflate.Write(source.ToArray(), 0, source.Length);
                }

                public int Decompress(ReadOnlyMemory<byte> source, Memory<byte> destination)
                {
                    if (Interlocked.Increment(ref _factory._decompressCalls) == _factory.FailOnDecompressCall)
                    {
                        throw new InvalidDataException("Simulated corrupt buffer");
                    }

                    using var deflate = new DeflateStream(new MemoryStream(source.ToArray()), CompressionMode.Decompress);
                    byte[] output = new byte[destination.Length];
                    int total = 0;
                    int read;
                    while (total < output.Length && (read = deflate.Read(output, total, output.Length - total)) > 0)
                    {
                        total += read;
                    }
                    output.AsSpan(0, total).CopyTo(destination.Span);
                    return total;
                }

                public void Dispose()
                {
                }
            }
        }

        /// <summary>
        /// A stream that fails once its length would pass a limit, like a dropped connection.
        /// </summary>
        private sealed class FailingStream : MemoryStream
        {
            private readonly int _failAtLength;

            public FailingStream(int failAtLength)
            {
                _failAtLength = failAtLength;
            }

            public override void Write(byte[] buffer, int offset, int count)
            {
                CheckLength(count);
                base.Write(buffer, offset, count);
            }

#if NET5_0_OR_GREATER
            public override void Write(ReadOnlySpan<byte> buffer)
            {
                CheckLength(buffer.Length);
                base.Write(buffer);
            }

            public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
            {
                CheckLength(buffer.Length);
                return base.WriteAsync(buffer, cancellationToken);
            }
#endif

            public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            {
                CheckLength(count);
                return base.WriteAsync(buffer, offset, count, cancellationToken);
            }

            public override void WriteByte(byte value)
            {
                CheckLength(1);
                base.WriteByte(value);
            }

            private void CheckLength(int count)
            {
                if (Length + count > _failAtLength)
                {
                    throw new IOException("Simulated broken connection");
                }
            }
        }
    }
}
