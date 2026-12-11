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
using Apache.Arrow.Memory;
using Apache.Arrow.Types;

namespace Apache.Arrow
{
    public class LargeListArray : Array
    {
        public class Builder : IArrowArrayBuilder<LargeListArray, Builder>, IDisposable
        {
            public IArrowArrayBuilder<IArrowArray, IArrowArrayBuilder<IArrowArray>> ValueBuilder { get; }

            public int Length => ValueOffsetsBufferBuilder.Length;

            private ArrowBuffer.Builder<long> ValueOffsetsBufferBuilder { get; }

            private ArrowBuffer.BitmapBuilder ValidityBufferBuilder { get; }

            public int NullCount { get; protected set; }

            private IArrowType DataType { get; }

            public Builder(IArrowType valueDataType) : this(new LargeListType(valueDataType), null)
            {
            }

            /// <summary>
            /// Creates a builder whose working memory comes from <paramref name="allocator"/>.
            /// </summary>
            /// <param name="valueDataType">The type of the list elements.</param>
            /// <param name="allocator">
            /// Allocator for the builder's working memory, which usually becomes the built array's
            /// memory. When <c>null</c>, the builder works in managed memory and copies
            /// what it builds into <see cref="MemoryAllocator.Default"/>, as builders always have.
            /// </param>
            public Builder(IArrowType valueDataType, MemoryAllocator allocator) : this(new LargeListType(valueDataType), allocator)
            {
            }

            public Builder(Field valueField) : this(new LargeListType(valueField), null)
            {
            }

            /// <summary>
            /// Creates a builder whose working memory comes from <paramref name="allocator"/>.
            /// </summary>
            /// <param name="valueField">The field describing the list elements.</param>
            /// <param name="allocator">
            /// Allocator for the builder's working memory, which usually becomes the built array's
            /// memory. When <c>null</c>, the builder works in managed memory and copies
            /// what it builds into <see cref="MemoryAllocator.Default"/>, as builders always have.
            /// </param>
            public Builder(Field valueField, MemoryAllocator allocator) : this(new LargeListType(valueField), allocator)
            {
            }

            internal Builder(LargeListType dataType, MemoryAllocator allocator)
            {
                ValueBuilder = ArrowArrayBuilderFactory.Build(dataType.ValueDataType, allocator);
                ValueOffsetsBufferBuilder = new ArrowBuffer.Builder<long>(0, allocator);
                ValidityBufferBuilder = new ArrowBuffer.BitmapBuilder(0, allocator);
                DataType = dataType;
            }

            public Builder Append()
            {
                ValueOffsetsBufferBuilder.Append(ValueBuilder.Length);
                ValidityBufferBuilder.Append(true);

                return this;
            }

            public Builder AppendNull()
            {
                ValueOffsetsBufferBuilder.Append(ValueBuilder.Length);
                ValidityBufferBuilder.Append(false);
                NullCount++;

                return this;
            }

            /// <summary>
            /// Releases the builder's working memory. Arrays already built are unaffected.
            /// </summary>
            /// <remarks>
            /// Disposal is required only when the working memory comes from an allocator whose
            /// <see cref="MemoryAllocator.Lifetime"/> is <see cref="AllocationLifetime.CallerOwned"/>;
            /// otherwise it only releases memory sooner.
            /// </remarks>
            public void Dispose()
            {
                Dispose(true);
                GC.SuppressFinalize(this);
            }

            protected virtual void Dispose(bool disposing)
            {
                if (disposing)
                {
                    (ValueBuilder as IDisposable)?.Dispose();
                    ValueOffsetsBufferBuilder.Dispose();
                    ValidityBufferBuilder.Dispose();
                }
            }

            public LargeListArray Build(MemoryAllocator allocator = default)
            {
                ValueOffsetsBufferBuilder.Append(ValueBuilder.Length);

                ArrowBuffer validityBuffer = default;
                ArrowBuffer offsetsBuffer = default;
                IArrowArray values = null;
                try
                {
                    validityBuffer = NullCount > 0
                                        ? ValidityBufferBuilder.Build(allocator)
                                        : ArrowBuffer.Empty;
                    offsetsBuffer = ValueOffsetsBufferBuilder.Build(allocator);
                    values = ValueBuilder.Build(allocator);

                    return new LargeListArray(DataType, Length - 1, offsetsBuffer, values, validityBuffer, NullCount, 0);
                }
                catch
                {
                    // A child that fails to build (for example a fixed-size list child of the wrong
                    // length) would otherwise leak the buffers already built.
                    validityBuffer.Dispose();
                    offsetsBuffer.Dispose();
                    values?.Dispose();
                    throw;
                }
            }

            public Builder Reserve(int capacity)
            {
                ValueOffsetsBufferBuilder.Reserve(capacity + 1);
                ValidityBufferBuilder.Reserve(capacity);
                return this;
            }

            public Builder Resize(int length)
            {
                ValueOffsetsBufferBuilder.Resize(length + 1);
                ValidityBufferBuilder.Resize(length);
                return this;
            }

            public Builder Clear()
            {
                ValueOffsetsBufferBuilder.Clear();
                ValueBuilder.Clear();
                ValidityBufferBuilder.Clear();
                NullCount = 0;
                return this;
            }
        }

        /// <summary>
        /// Gets the array that holds the values of all the lists.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this array: don't dispose it, because that releases memory
        /// this array still uses. It remains valid only until this array is disposed. To keep it
        /// longer, use <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the
        /// result when done.
        /// </remarks>
        public IArrowArray Values { get; }

        public ArrowBuffer ValueOffsetsBuffer => Data.Buffers[1];

        // A zero-length array may have an empty offsets buffer (e.g. when read from IPC).
        private static ReadOnlySpan<long> ZeroOffset => new long[] { 0 };

        public ReadOnlySpan<long> ValueOffsets => Length == 0 && ValueOffsetsBuffer.IsEmpty
            ? ZeroOffset
            : ValueOffsetsBuffer.Span.CastTo<long>().Slice(Offset, Length + 1);

        /// <summary>
        /// Creates a list array from an offsets buffer, a values array and a validity bitmap.
        /// </summary>
        /// <remarks>
        /// The new array takes ownership of <paramref name="values"/>,
        /// <paramref name="valueOffsetsBuffer"/> and <paramref name="nullBitmapBuffer"/> without
        /// adding references to them. Disposing the new array releases their memory, and disposing
        /// an input releases memory the new array still uses. To keep using the values array
        /// independently, pass <c>ArrowArrayFactory.BuildArray(values.Data.Retain())</c> instead;
        /// for a buffer, pass <c>buffer.Retain()</c>.
        /// </remarks>
        public LargeListArray(IArrowType dataType, int length,
            ArrowBuffer valueOffsetsBuffer, IArrowArray values,
            ArrowBuffer nullBitmapBuffer, int nullCount = 0, int offset = 0)
            : this(new ArrayData(dataType, length, nullCount, offset,
                new[] { nullBitmapBuffer, valueOffsetsBuffer }, new[] { values.Data }),
                values)
        {
        }

        public LargeListArray(ArrayData data)
            : this(data, ArrowArrayFactory.BuildArray(data.Children[0]))
        {
        }

        private LargeListArray(ArrayData data, IArrowArray values) : base(data)
        {
            data.EnsureBufferCount(2);
            data.EnsureDataType(ArrowTypeId.LargeList);
            Values = values;
        }

        public override void Accept(IArrowArrayVisitor visitor) => Accept(this, visitor);

        public int GetValueLength(int index)
        {
            if (index < 0 || index >= Length)
            {
                throw new ArgumentOutOfRangeException(nameof(index));
            }

            if (IsNull(index))
            {
                return 0;
            }

            ReadOnlySpan<long> offsets = ValueOffsets;
            return checked((int)(offsets[index + 1] - offsets[index]));
        }

        public IArrowArray GetSlicedValues(int index)
        {
            if (index < 0 || index >= Length)
            {
                throw new ArgumentOutOfRangeException(nameof(index));
            }

            if (IsNull(index))
            {
                return null;
            }

            return ArrowArrayFactory.Slice(Values, checked((int)ValueOffsets[index]), GetValueLength(index));
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Values?.Dispose();
            }
            base.Dispose(disposing);
        }
    }
}
