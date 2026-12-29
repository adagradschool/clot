# What comes from others

- **`clot/restate_tests.blood`** has tests ported from [restatedev/e2e](https://github.com/restatedev/e2e). Its licence is below.
- **`bench/`** has no code of others. Its scripts download [restatedev/durable-execution-benchmark](https://github.com/restatedev/durable-execution-benchmark) (Apache 2.0) and, for clusters, change their copy of its load generator.
- **The program `clot`** is built with Blood and has parts of its libraries in it, and on Linux the C library musl. Their licences are in [packages/NOTICES](packages/NOTICES), which every package has as well.

## restatedev/e2e

```
MIT License

Copyright (c) 2023 - Restate Software, Inc., Restate GmbH

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE
```
