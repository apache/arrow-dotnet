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
using System.Collections.Generic;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;

namespace Apache.Arrow
{
    public class MapArray : ListArray // MapArray = ListArray(StructArray("key", "value")) 
    {
        // Same as ListArray.Builder, but with KeyBuilder
        public new class Builder : IArrowArrayBuilder<MapArray, Builder>, IDisposable
        {
            public IArrowArrayBuilder<IArrowArray, IArrowArrayBuilder<IArrowArray>> KeyBuilder { get; }
            public IArrowArrayBuilder<IArrowArray, IArrowArrayBuilder<IArrowArray>> ValueBuilder { get; }

            public int Length => ValueOffsetsBufferBuilder.Length;

            private ArrowBuffer.Builder<int> ValueOffsetsBufferBuilder { get; }

            private ArrowBuffer.BitmapBuilder ValidityBufferBuilder { get; }

            public int NullCount { get; protected set; }

            public MapType DataType { get; }

            public Builder(MapType type)
                : this(type, null)
            {
            }

            /// <summary>
            /// Creates a builder whose working memory comes from <paramref name="allocator"/>.
            /// </summary>
            /// <param name="type">The map type to build.</param>
            /// <param name="allocator">
            /// Allocator for the builder's working memory, which usually becomes the built array's
            /// memory. When <c>null</c>, the builder works in managed memory and copies
            /// what it builds into <see cref="MemoryAllocator.Default"/>, as builders always have.
            /// </param>
            public Builder(MapType type, MemoryAllocator allocator)
            {
                KeyBuilder = ArrowArrayBuilderFactory.Build(type.KeyField.DataType, allocator);
                try
                {
                    ValueBuilder = ArrowArrayBuilderFactory.Build(type.ValueField.DataType, allocator);
                    ValueOffsetsBufferBuilder = new ArrowBuffer.Builder<int>(0, allocator);
                    ValidityBufferBuilder = new ArrowBuffer.BitmapBuilder(0, allocator);
                }
                catch
                {
                    // For example an unsupported value type, or an allocator that has run out of
                    // its budget. No builder is returned for the caller to dispose, so release what
                    // the key builder has allocated.
                    (KeyBuilder as IDisposable)?.Dispose();
                    (ValueBuilder as IDisposable)?.Dispose();
                    ValueOffsetsBufferBuilder?.Dispose();
                    throw;
                }
                DataType = type;
            }

            /// <summary>
            /// Start a new variable-length list slot
            ///
            /// This function should be called before beginning to append elements to the
            /// value builder
            /// </summary>
            /// <returns></returns>
            public Builder Append()
            {
                ValueOffsetsBufferBuilder.Append(KeyBuilder.Length);
                ValidityBufferBuilder.Append(true);

                return this;
            }

            public Builder AppendNull()
            {
                ValueOffsetsBufferBuilder.Append(KeyBuilder.Length);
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
                    (KeyBuilder as IDisposable)?.Dispose();
                    (ValueBuilder as IDisposable)?.Dispose();
                    ValueOffsetsBufferBuilder.Dispose();
                    ValidityBufferBuilder.Dispose();
                }
            }

            public MapArray Build(MemoryAllocator allocator = default)
            {
                ValueOffsetsBufferBuilder.Append(KeyBuilder.Length);

                ArrowBuffer validityBuffer = default;
                ArrowBuffer offsetsBuffer = default;
                IArrowArray keys = null;
                IArrowArray values = null;
                try
                {
                    validityBuffer = NullCount > 0 ? ValidityBufferBuilder.Build(allocator) : ArrowBuffer.Empty;
                    keys = KeyBuilder.Build(allocator);
                    values = ValueBuilder.Build(allocator);
                    offsetsBuffer = ValueOffsetsBufferBuilder.Build(allocator);

                    StructArray structs = new StructArray(
                        DataType.KeyValueType, KeyBuilder.Length,
                        new IArrowArray[] { keys, values },
                        ArrowBuffer.Empty, 0
                    );

                    return new MapArray(DataType, Length - 1, offsetsBuffer, structs, validityBuffer, NullCount);
                }
                catch
                {
                    // A child that fails to build (for example a fixed-size list child of the wrong
                    // length) would otherwise leak the buffers already built.
                    validityBuffer.Dispose();
                    offsetsBuffer.Dispose();
                    keys?.Dispose();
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
                KeyBuilder.Clear();
                ValueBuilder.Clear();
                ValidityBufferBuilder.Clear();
                NullCount = 0;
                return this;
            }

        }

        /// <summary>
        /// Gets the struct array of key-value entries for all the maps.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this array: don't dispose it, because that releases memory
        /// this array still uses. It remains valid only until this array is disposed. To keep it
        /// longer, use <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the
        /// result when done.
        /// </remarks>
        public StructArray KeyValues => base.Values as StructArray;
        /// <summary>
        /// Gets the keys of all the maps.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this array: don't dispose it, because that releases memory
        /// this array still uses. It remains valid only until this array is disposed. To keep it
        /// longer, use <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the
        /// result when done.
        /// </remarks>
        public IArrowArray Keys => KeyValues.Fields[0];
        /// <summary>
        /// Gets the values of all the maps.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this array: don't dispose it, because that releases memory
        /// this array still uses. It remains valid only until this array is disposed. To keep it
        /// longer, use <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the
        /// result when done.
        /// </remarks>
        public new IArrowArray Values => KeyValues.Fields[1];

        /// <summary>
        /// Creates a map array from an offsets buffer, a struct array of key-value entries and a
        /// validity bitmap.
        /// </summary>
        /// <remarks>
        /// The new array takes ownership of <paramref name="structs"/>,
        /// <paramref name="valueOffsetsBuffer"/> and <paramref name="nullBitmapBuffer"/> without
        /// adding references to them. Disposing the new array releases their memory, and disposing
        /// an input releases memory the new array still uses. To keep using the entries array
        /// independently, pass <c>ArrowArrayFactory.BuildArray(structs.Data.Retain())</c> instead;
        /// for a buffer, pass <c>buffer.Retain()</c>.
        /// </remarks>
        public MapArray(IArrowType dataType, int length,
            ArrowBuffer valueOffsetsBuffer, IArrowArray structs,
            ArrowBuffer nullBitmapBuffer, int nullCount = 0, int offset = 0)
            : this(
                  new ArrayData(
                      dataType, length, nullCount, offset, new[] { nullBitmapBuffer, valueOffsetsBuffer },
                      new[] { structs.Data }
                  ), structs)
        {
        }

        public MapArray(ArrayData data)
            : this(data, ArrowArrayFactory.BuildArray(data.Children[0]))
        {
        }

        private MapArray(ArrayData data, IArrowArray structs) : base(data, structs, ArrowTypeId.Map)
        {
        }

        public override void Accept(IArrowArrayVisitor visitor)
        {
            switch (visitor)
            {
                case IArrowArrayVisitor<MapArray> typedVisitor:
                    typedVisitor.Visit(this);
                    break;
                default:
                    base.Accept(visitor);
                    break;
            }
        }

        public IEnumerable<Tuple<K, V>> GetTuples<TKeyArray, K, TValueArray, V>(int index, Func<TKeyArray, int, K> getKey, Func<TValueArray, int, V> getValue)
            where TKeyArray : Array where TValueArray : Array
        {
            ReadOnlySpan<int> offsets = ValueOffsets;
            // Get key values
            int start = offsets[index];
            int end = offsets[index + 1];

            TKeyArray keyArray = KeyValues.Fields[0] as TKeyArray;
            TValueArray valueArray = KeyValues.Fields[1] as TValueArray;

            for (int i = start; i < end; i++)
            {
                yield return new Tuple<K, V>(getKey(keyArray, i), getValue(valueArray, i));
            }
        }

        public IEnumerable<KeyValuePair<K, V>> GetKeyValuePairs<TKeyArray, K, TValueArray, V>(int index, Func<TKeyArray, int, K> getKey, Func<TValueArray, int, V> getValue)
            where TKeyArray : Array where TValueArray : Array
        {
            ReadOnlySpan<int> offsets = ValueOffsets;
            // Get key values
            int start = offsets[index];
            int end = offsets[index + 1];

            TKeyArray keyArray = KeyValues.Fields[0] as TKeyArray;
            TValueArray valueArray = KeyValues.Fields[1] as TValueArray;

            for (int i = start; i < end; i++)
            {
                yield return new KeyValuePair<K, V>(getKey(keyArray, i), getValue(valueArray, i));
            }
        }
    }
}
