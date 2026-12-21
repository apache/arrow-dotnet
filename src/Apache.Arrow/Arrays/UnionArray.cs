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
using System.Threading;
using Apache.Arrow.Types;

namespace Apache.Arrow
{
    public abstract class UnionArray : IArrowArray
    {
        protected IReadOnlyList<IArrowArray> _fields;

        /// <summary>
        /// Gets the child arrays, one per union member.
        /// </summary>
        /// <remarks>
        /// The returned arrays belong to this array: don't dispose them, because that releases
        /// memory this array still uses. They remain valid only until this array is disposed. To
        /// keep an array longer, use <c>ArrowArrayFactory.BuildArray(array.Data.Retain())</c> and
        /// dispose the result when done.
        /// </remarks>
        public IReadOnlyList<IArrowArray> Fields =>
            LazyInitializer.EnsureInitialized(ref _fields, InitializeFields);

        public ArrayData Data { get; }

        public UnionType Type => (UnionType)Data.DataType;

        public UnionMode Mode => Type.Mode;

        public ArrowBuffer TypeBuffer => Data.Buffers[0];

        public ReadOnlySpan<byte> TypeIds => TypeBuffer.Span.Slice(Offset, Length);

        public int Length => Data.Length;

        public int Offset => Data.Offset;

        public int NullCount => Data.GetNullCount();

        public bool IsValid(int index) =>
            NullCount == 0 || FieldIsValid(Fields[Type.GetChildIndex(TypeIds[index])], index);

        public bool IsNull(int index) => !IsValid(index);

        protected UnionArray(ArrayData data)
        {
            Data = data;
            data.EnsureDataType(ArrowTypeId.Union);
        }

        public static UnionArray Create(ArrayData data)
        {
            return ((UnionType)data.DataType).Mode switch
            {
                UnionMode.Dense => new DenseUnionArray(data),
                UnionMode.Sparse => new SparseUnionArray(data),
                _ => throw new InvalidOperationException("unknown union mode in array creation")
            };
        }

        public void Accept(IArrowArrayVisitor visitor) => Array.Accept(this, visitor);

        protected abstract bool FieldIsValid(IArrowArray field, int index);

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (disposing)
            {
                Data.Dispose();
            }
        }

        protected static void ValidateMode(UnionMode expected, UnionMode actual)
        {
            if (expected != actual)
            {
                throw new ArgumentException(
                    $"Specified union mode <{actual}> does not match expected mode <{expected}>",
                    "Mode");
            }
        }

        internal static int ComputeNullCount(ArrayData data)
        {
            return ((UnionType)data.DataType).Mode switch
            {
                UnionMode.Sparse => SparseUnionArray.ComputeNullCount(data),
                UnionMode.Dense => DenseUnionArray.ComputeNullCount(data),
                _ => throw new InvalidOperationException("unknown union mode in null count computation")
            };
        }

        private IReadOnlyList<IArrowArray> InitializeFields()
        {
            IArrowArray[] result = new IArrowArray[Data.Children.Length];
            for (int i = 0; i < Data.Children.Length; i++)
            {
                var childData = Data.Children[i];
                if (Mode == UnionMode.Sparse && (Data.Offset != 0 || childData.Length != Data.Length))
                {
                    // We only slice the child data for sparse mode,
                    // so that the sliced value offsets remain valid in dense mode
                    childData = childData.Slice(Data.Offset, Data.Length);
                }
                result[i] = ArrowArrayFactory.BuildArray(childData);
            }
            return result;
        }
    }
}
