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
    public class FixedSizeListArray : Array
    {
        public class Builder : IArrowArrayBuilder<FixedSizeListArray, Builder>, IDisposable
        {
            public IArrowArrayBuilder<IArrowArray, IArrowArrayBuilder<IArrowArray>> ValueBuilder { get; }

            public int Length { get; protected set; }

            private ArrowBuffer.BitmapBuilder ValidityBufferBuilder { get; }

            public int NullCount => ValidityBufferBuilder.UnsetBitCount;

            private FixedSizeListType DataType { get; }

            private int ExpectedValueLength => Length * DataType.ListSize;

            public Builder(IArrowType valueDataType, int listSize) : this(new FixedSizeListType(valueDataType, listSize), null)
            {
            }

            /// <summary>
            /// Creates a builder whose working memory comes from <paramref name="allocator"/>.
            /// </summary>
            /// <param name="valueDataType">The type of the list elements.</param>
            /// <param name="listSize">The number of elements in each list.</param>
            /// <param name="allocator">
            /// Allocator for the builder's working memory, which usually becomes the built array's
            /// memory. When <c>null</c>, the builder works in managed memory and copies
            /// what it builds into <see cref="MemoryAllocator.Default"/>, as builders always have.
            /// </param>
            public Builder(IArrowType valueDataType, int listSize, MemoryAllocator allocator) : this(new FixedSizeListType(valueDataType, listSize), allocator)
            {
            }

            public Builder(Field valueField, int listSize) : this(new FixedSizeListType(valueField, listSize), null)
            {
            }

            /// <summary>
            /// Creates a builder whose working memory comes from <paramref name="allocator"/>.
            /// </summary>
            /// <param name="valueField">The field describing the list elements.</param>
            /// <param name="listSize">The number of elements in each list.</param>
            /// <param name="allocator">
            /// Allocator for the builder's working memory, which usually becomes the built array's
            /// memory. When <c>null</c>, the builder works in managed memory and copies
            /// what it builds into <see cref="MemoryAllocator.Default"/>, as builders always have.
            /// </param>
            public Builder(Field valueField, int listSize, MemoryAllocator allocator) : this(new FixedSizeListType(valueField, listSize), allocator)
            {
            }

            internal Builder(FixedSizeListType dataType, MemoryAllocator allocator)
            {
                ValueBuilder = ArrowArrayBuilderFactory.Build(dataType.ValueDataType, allocator);
                ValidityBufferBuilder = new ArrowBuffer.BitmapBuilder(0, allocator);
                DataType = dataType;
            }

            /// <summary>
            /// Start a new fixed-length list slot
            ///
            /// This function should be called before beginning to append elements to the
            /// value builder
            /// </summary>
            /// <returns></returns>
            public Builder Append()
            {
                ValidateChildLength();

                ValidityBufferBuilder.Append(true);
                Length++;

                return this;
            }

            public Builder AppendNull()
            {
                ValidateChildLength();

                ValidityBufferBuilder.Append(false);
                for (int i = 0; i < DataType.ListSize; i++)
                {
                    ValueBuilder.AppendNull();
                }
                Length++;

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
                    ValidityBufferBuilder.Dispose();
                }
            }

            public FixedSizeListArray Build(MemoryAllocator allocator = default)
            {
                ValidateChildLength();

                int nullCount = NullCount;
                ArrowBuffer validityBuffer = default;
                IArrowArray values = null;
                try
                {
                    validityBuffer = nullCount > 0
                                        ? ValidityBufferBuilder.Build(allocator)
                                        : ArrowBuffer.Empty;
                    values = ValueBuilder.Build(allocator);

                    return new FixedSizeListArray(DataType, Length, values, validityBuffer, nullCount, 0);
                }
                catch
                {
                    // A child that fails to build (for example a fixed-size list child of the wrong
                    // length) would otherwise leak the buffers already built.
                    validityBuffer.Dispose();
                    values?.Dispose();
                    throw;
                }
            }

            public Builder Reserve(int capacity)
            {
                ValidityBufferBuilder.Reserve(capacity);
                ValueBuilder.Reserve(DataType.ListSize * capacity);
                return this;
            }

            public Builder Resize(int length)
            {
                ValidateChildLength();

                ValidityBufferBuilder.Resize(length);
                ValueBuilder.Resize(DataType.ListSize * length);
                Length = length;
                return this;
            }

            public Builder Clear()
            {
                ValueBuilder.Clear();
                ValidityBufferBuilder.Clear();
                Length = 0;
                return this;
            }

            void ValidateChildLength()
            {
                if (ValueBuilder.Length != ExpectedValueLength)
                {
                    int actualLength = ValueBuilder.Length - ExpectedValueLength + DataType.ListSize;
                    throw new ArgumentOutOfRangeException($"Lists of length: {actualLength} do not conform to the fixed size: " + DataType.ListSize);
                }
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

        /// <summary>
        /// Creates a fixed-size list array from a values array and a validity bitmap.
        /// </summary>
        /// <remarks>
        /// The new array takes ownership of <paramref name="values"/> and
        /// <paramref name="nullBitmapBuffer"/> without adding references to them. Disposing the new
        /// array releases their memory, and disposing an input releases memory the new array still
        /// uses. To keep using the values array independently, pass
        /// <c>ArrowArrayFactory.BuildArray(values.Data.Retain())</c> instead; for a buffer, pass
        /// <c>buffer.Retain()</c>.
        /// </remarks>
        public FixedSizeListArray(IArrowType dataType, int length,
            IArrowArray values, ArrowBuffer nullBitmapBuffer,
            int nullCount = 0, int offset = 0)
            : this(new ArrayData(dataType, length, nullCount, offset,
                new[] { nullBitmapBuffer }, new[] { values.Data }),
                values)
        {
        }

        public FixedSizeListArray(ArrayData data)
            : this(data, ArrowArrayFactory.BuildArray(data.Children[0]))
        {
        }

        private FixedSizeListArray(ArrayData data, IArrowArray values) : base(data)
        {
            data.EnsureBufferCount(1);
            data.EnsureDataType(ArrowTypeId.FixedSizeList);
            Values = values;
        }

        public override void Accept(IArrowArrayVisitor visitor) => Accept(this, visitor);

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

            index += Data.Offset;

            int length = ((FixedSizeListType)Data.DataType).ListSize;
            return ArrowArrayFactory.Slice(Values, index * length, length);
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
