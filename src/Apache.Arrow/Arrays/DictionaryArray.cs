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
using Apache.Arrow.Types;

namespace Apache.Arrow
{
    public class DictionaryArray : Array
    {
        /// <summary>
        /// Gets the dictionary of distinct values.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this array: don't dispose it, because that releases memory
        /// this array still uses. It remains valid only until this array is disposed. To keep it
        /// longer, use <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the
        /// result when done.
        /// </remarks>
        public IArrowArray Dictionary { get; }
        /// <summary>
        /// Gets the indices into the dictionary.
        /// </summary>
        /// <remarks>
        /// The returned array belongs to this array: don't dispose it, because that releases memory
        /// this array still uses. It remains valid only until this array is disposed. To keep it
        /// longer, use <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and dispose the
        /// result when done.
        /// </remarks>
        public IArrowArray Indices { get; }
        public ArrowBuffer IndicesBuffer => Data.Buffers[1];

        public DictionaryArray(ArrayData data) : base(data)
        {
            data.EnsureBufferCount(2);
            data.EnsureDataType(ArrowTypeId.Dictionary);

            if (data.Dictionary == null)
            {
                throw new ArgumentException($"{nameof(data.Dictionary)} must not be null");
            }

            var dicType = (DictionaryType)data.DataType;
            data.Dictionary.EnsureDataType(dicType.ValueType.TypeId);

            var indicesData = new ArrayData(dicType.IndexType, data.Length, data.NullCount, data.Offset, data.Buffers, data.Children);

            Indices = ArrowArrayFactory.BuildArray(indicesData);
            Dictionary = ArrowArrayFactory.BuildArray(data.Dictionary);
        }

        /// <summary>
        /// Creates a dictionary array from an indices array and a dictionary.
        /// </summary>
        /// <remarks>
        /// The new array takes ownership of <paramref name="indicesArray"/> and
        /// <paramref name="dictionary"/> without adding references to them. Disposing the new array
        /// releases their memory, and disposing an input releases memory the new array still uses.
        /// To keep using an input array independently, pass
        /// <c>ArrowArrayFactory.BuildArray(input.Data.Retain())</c> instead.
        /// </remarks>
        public DictionaryArray(DictionaryType dataType, IArrowArray indicesArray, IArrowArray dictionary) :
            base(new ArrayData(dataType, indicesArray.Length, indicesArray.Data.NullCount, indicesArray.Data.Offset, indicesArray.Data.Buffers, indicesArray.Data.Children, dictionary.Data))
        {
            Data.EnsureBufferCount(2);

            indicesArray.Data.EnsureDataType(dataType.IndexType.TypeId);
            dictionary.Data.EnsureDataType(dataType.ValueType.TypeId);

            Indices = indicesArray;
            Dictionary = dictionary;
        }

        public override void Accept(IArrowArrayVisitor visitor) => Accept(this, visitor);

        public IEnumerable<int> EnumeratePhysicalIndices() => GetIndexes().EnumeratePhysicalIndices();

        internal IIndexes GetIndexes()
        {
            if (Indices is IIndexes indexes)
            {
                return indexes;
            }
            throw new NotSupportedException($"Unsupported index array type: {Indices.Data.DataType}");
        }
    }
}
