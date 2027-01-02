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
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using Apache.Arrow.C;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Tests
{
    public class AllocationLifetimeTests
    {
        public static IEnumerable<object[]> Lifetimes() => new[]
        {
            new object[] { AllocationLifetime.GarbageCollected },
            new object[] { AllocationLifetime.CallerOwned },
            new object[] { AllocationLifetime.Finalized },
        };

        [Fact]
        public void DefaultValueIsUnspecified()
        {
            Assert.Equal(AllocationLifetime.Unspecified, default(AllocationLifetime));
        }

        [Theory]
        [InlineData(AllocationLifetime.Unspecified)]
        [InlineData((AllocationLifetime)99)]
        public void ConstructorRejectsInvalidLifetime(AllocationLifetime lifetime)
        {
            var owner = new TrackingOwner(64);

            var ex = Assert.Throws<ArgumentOutOfRangeException>(() => new ArrowBuffer(owner, lifetime));

            Assert.Equal("lifetime", ex.ParamName);
            Assert.False(owner.IsDisposed);
        }

        [Fact]
        public void ConstructorRejectsNullOwner()
        {
            var ex = Assert.Throws<ArgumentNullException>(() => new ArrowBuffer(null, AllocationLifetime.CallerOwned));

            Assert.Equal("memoryOwner", ex.ParamName);
        }

        [Theory]
        [MemberData(nameof(Lifetimes))]
        public void WrapsMemoryWithoutCopying(AllocationLifetime lifetime)
        {
            var owner = new TrackingOwner(64);
            owner.Memory.Span[3] = 42;

            using var buffer = new ArrowBuffer(owner, lifetime);

            Assert.Equal(64, buffer.Length);
            Assert.Equal(42, buffer.Span[3]);
            Assert.True(buffer.Span.Overlaps(owner.Memory.Span));
        }

        [Theory]
        [MemberData(nameof(Lifetimes))]
        public void DisposeDisposesOwner(AllocationLifetime lifetime)
        {
            var owner = new TrackingOwner(64);
            var buffer = new ArrowBuffer(owner, lifetime);

            buffer.Dispose();

            Assert.True(owner.IsDisposed);
        }

        [Theory]
        [MemberData(nameof(Lifetimes))]
        public void OwnerIsDisposedWhenLastReferenceIsDisposed(AllocationLifetime lifetime)
        {
            var owner = new TrackingOwner(64);
            var buffer = new ArrowBuffer(owner, lifetime);
            var retained = buffer.Retain();

            buffer.Dispose();
            Assert.False(owner.IsDisposed);

            retained.Dispose();
            Assert.True(owner.IsDisposed);
        }

        [Theory]
        [InlineData(AllocationLifetime.GarbageCollected, false)]
        [InlineData(AllocationLifetime.CallerOwned, false)]
        [InlineData(AllocationLifetime.Finalized, true)]
        public void AbandonedBufferIsReleasedOnlyWhenFinalized(AllocationLifetime lifetime, bool expectReleased)
        {
            var owner = new TrackingOwner(64);

            Abandon(owner, lifetime, retain: false);
            CollectAndFinalize();

            Assert.Equal(expectReleased, owner.IsDisposed);
        }

        /// <summary>
        /// Applications call the internal single-argument constructor through reflection, so it
        /// must keep existing, and keep its historical (finalized) behaviour.
        /// </summary>
        [Fact]
        public void InternalConstructorRemainsAvailableThroughReflection()
        {
            var owner = new TrackingOwner(64);

            AbandonThroughReflection(owner);
            CollectAndFinalize();

            Assert.True(owner.IsDisposed);
        }

        [Theory]
        [InlineData(AllocationLifetime.GarbageCollected, false)]
        [InlineData(AllocationLifetime.CallerOwned, false)]
        [InlineData(AllocationLifetime.Finalized, true)]
        public void RetainedReferencesHaveTheSameLifetime(AllocationLifetime lifetime, bool expectReleased)
        {
            var owner = new TrackingOwner(64);

            // Disposes the original buffer and abandons only the retained reference
            Abandon(owner, lifetime, retain: true);
            CollectAndFinalize();

            Assert.Equal(expectReleased, owner.IsDisposed);
        }

        [Fact]
        public void AllocatorsAreFinalizedByDefault()
        {
            Assert.Equal(AllocationLifetime.Finalized, new NativeMemoryAllocator().Lifetime);
            Assert.Equal(AllocationLifetime.Finalized, new TrackingAllocator(lifetime: null).Lifetime);
        }

        [Theory]
        [InlineData(AllocationLifetime.CallerOwned, false)]
        [InlineData(AllocationLifetime.Finalized, true)]
        public void BuildersUseTheAllocatorsLifetime(AllocationLifetime lifetime, bool expectReleased)
        {
            var allocator = new TrackingAllocator(lifetime);

            AbandonBuiltArray(allocator);
            CollectAndFinalize();

            Assert.NotEmpty(allocator.Owners);
            Assert.All(allocator.Owners, owner => Assert.Equal(expectReleased, owner.IsDisposed));
        }

        [Fact]
        public void TestMemoryAllocatorStillReportsAbandonedArrayAfterCollection()
        {
            var allocator = new TestMemoryAllocator();

            AbandonBuiltArray(allocator);
            CollectAndFinalize();

            Assert.True(allocator.Rented > 0);
            Assert.Throws<Xunit.Sdk.FailException>(allocator.AssertNoOutstandingAllocations);
        }

        [Theory]
        [InlineData(AllocationLifetime.CallerOwned, false)]
        [InlineData(AllocationLifetime.Finalized, true)]
        public void ConcatenationUsesTheAllocatorsLifetime(AllocationLifetime lifetime, bool expectReleased)
        {
            var allocator = new TrackingAllocator(lifetime);

            AbandonConcatenatedArray(allocator);
            CollectAndFinalize();

            Assert.NotEmpty(allocator.Owners);
            Assert.All(allocator.Owners, owner => Assert.Equal(expectReleased, owner.IsDisposed));
        }

        [Theory]
        [InlineData(AllocationLifetime.CallerOwned, false)]
        [InlineData(AllocationLifetime.Finalized, true)]
        public void DictionaryMessageBodiesUseTheReadersLifetime(AllocationLifetime lifetime, bool expectReleased)
        {
            byte[] stream = WriteDictionaryStream();
            var allocator = new TrackingAllocator(lifetime);

            AbandonReadBatch(stream, allocator);
            CollectAndFinalize();

            // The reader allocates the dictionary message's body, then the record batch's.
            Assert.Equal(2, allocator.Owners.Count);
            Assert.Equal(expectReleased, allocator.Owners[0].IsDisposed);
        }

        [Fact]
        public void BuildersDisposeCallerOwnedMemoryWithTheArray()
        {
            var allocator = new TrackingAllocator(AllocationLifetime.CallerOwned);

            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 100)).AppendNull().Build(allocator).Dispose();

            Assert.NotEmpty(allocator.Owners);
            Assert.All(allocator.Owners, owner => Assert.True(owner.IsDisposed));
        }

        [Theory]
        [InlineData(AllocationLifetime.Unspecified)]
        [InlineData((AllocationLifetime)42)]
        public void AllocatorReportingAnInvalidLifetimeIsRejectedBeforeAllocating(AllocationLifetime lifetime)
        {
            var allocator = new TrackingAllocator(lifetime);

            Assert.Throws<InvalidOperationException>(() => allocator.Allocate(16));
            Assert.Throws<InvalidOperationException>(() => new Int32Array.Builder().Append(1).Build(allocator));

            // Nothing was allocated, so nothing is left for anyone to release
            Assert.Empty(allocator.Owners);
        }

        [Theory]
        [InlineData(AllocationLifetime.Unspecified)]
        [InlineData((AllocationLifetime)42)]
        public void MessageBodyReleasesTheBodyWhenTheLifetimeIsInvalid(AllocationLifetime lifetime)
        {
            var owner = new TrackingOwner(16);

            Assert.Throws<ArgumentOutOfRangeException>(() => new MessageBody(owner, lifetime));
            Assert.True(owner.IsDisposed);
        }

        [Fact]
        public unsafe void ExportedCallerOwnedMemoryIsReleasedByTheConsumer()
        {
            const int length = 16;
            var owner = new TrackingOwner(length * sizeof(int));
            for (int i = 0; i < length; i++)
            {
                owner.Memory.Span[i * sizeof(int)] = (byte)i;
            }

            var array = new Int32Array(new ArrowBuffer(owner, AllocationLifetime.CallerOwned), ArrowBuffer.Empty, length, 0, 0);
            CArrowArray* cArray = CArrowArray.Create();
            try
            {
                CArrowArrayExporter.ExportArray(array, cArray);

                // The export holds its own reference to the memory
                array.Dispose();
                Assert.False(owner.IsDisposed);

                using (var imported = (Int32Array)CArrowArrayImporter.ImportArray(cArray, array.Data.DataType))
                {
                    Assert.Equal(Enumerable.Range(0, length).Select(i => (int?)i), imported.ToList());
                }

                Assert.True(owner.IsDisposed);
            }
            finally
            {
                CArrowArray.Free(cArray);
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void Abandon(TrackingOwner owner, AllocationLifetime lifetime, bool retain)
        {
            var buffer = new ArrowBuffer(owner, lifetime);
            if (retain)
            {
                buffer.Retain();
                buffer.Dispose();
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void AbandonThroughReflection(TrackingOwner owner)
        {
            ConstructorInfo constructor = typeof(ArrowBuffer).GetConstructor(
                BindingFlags.Instance | BindingFlags.NonPublic, null, new[] { typeof(IMemoryOwner<byte>) }, null);
            Assert.NotNull(constructor);

            var buffer = (ArrowBuffer)constructor.Invoke(new object[] { owner });
            Assert.Equal(64, buffer.Length);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void AbandonBuiltArray(MemoryAllocator allocator)
        {
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 100)).AppendNull().Build(allocator);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void AbandonConcatenatedArray(MemoryAllocator allocator)
        {
            using var first = new Int32Array.Builder().AppendRange(Enumerable.Range(0, 10)).AppendNull().Build();
            using var second = new Int32Array.Builder().AppendRange(Enumerable.Range(10, 10)).Build();

            ArrowArrayConcatenator.Concatenate(new IArrowArray[] { first, second }, allocator);
        }

        /// <summary>
        /// An uncompressed stream with one batch of a dictionary-encoded string column, so the
        /// dictionary's buffers are views of its message body.
        /// </summary>
        private static byte[] WriteDictionaryStream()
        {
            var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
            var schema = new Schema.Builder().Field(f => f.Name("d").DataType(type).Nullable(false)).Build();
            using StringArray dictionary = new StringArray.Builder().Append("a").Append("b").Build();
            using Int32Array indices = new Int32Array.Builder().Append(0).Append(1).Append(0).Build();
            var batch = new RecordBatch(schema, new IArrowArray[] { new DictionaryArray(type, indices, dictionary) }, 3);

            var stream = new MemoryStream();
            using (var writer = new ArrowStreamWriter(stream, schema, leaveOpen: true))
            {
                writer.WriteRecordBatch(batch);
                writer.WriteEnd();
            }
            return stream.ToArray();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void AbandonReadBatch(byte[] stream, MemoryAllocator allocator)
        {
            var reader = new ArrowStreamReader(new MemoryStream(stream), allocator);
            reader.ReadNextRecordBatch();
        }

        private static void CollectAndFinalize()
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        private sealed class TrackingOwner : IMemoryOwner<byte>
        {
            private readonly byte[] _array;
            private int _disposed;

            public TrackingOwner(int length)
            {
                _array = new byte[length];
            }

            public Memory<byte> Memory => _array;

            public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

            public void Dispose() => Interlocked.Exchange(ref _disposed, 1);
        }

        private sealed class TrackingAllocator : MemoryAllocator
        {
            private readonly AllocationLifetime? _lifetime;
            private readonly List<TrackingOwner> _owners = new List<TrackingOwner>();

            public TrackingAllocator(AllocationLifetime? lifetime)
            {
                _lifetime = lifetime;
            }

            public override AllocationLifetime Lifetime => _lifetime ?? base.Lifetime;

            public IReadOnlyList<TrackingOwner> Owners
            {
                get
                {
                    lock (_owners)
                    {
                        return _owners.ToArray();
                    }
                }
            }

            protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
            {
                var owner = new TrackingOwner(length);
                lock (_owners)
                {
                    _owners.Add(owner);
                }

                bytesAllocated = length;
                return owner;
            }
        }
    }
}
