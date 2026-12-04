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

namespace Apache.Arrow
{
    public interface IArrowArray : IDisposable
    {
        bool IsNull(int index);

        bool IsValid(int index);

        int Length { get; }

        int Offset { get; }

        int NullCount { get; }

        /// <summary>
        /// Gets the array's data: its type, length, buffers and children.
        /// </summary>
        /// <remarks>
        /// The data belongs to the array: don't dispose it, because that releases memory the array
        /// still uses. To keep the data after the array is disposed, use
        /// <see cref="ArrayData.Retain"/> and dispose the result when done.
        /// </remarks>
        ArrayData Data { get; }

        void Accept(IArrowArrayVisitor visitor);
    }
}
