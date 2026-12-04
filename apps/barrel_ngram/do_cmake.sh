#!/bin/sh -x
# Configure the NIF build under _build/cmake (`./do_cmake.sh [cmake args]`),
# or build it (`./do_cmake.sh build`). The build passes an explicit job
# count: BSD make rejects the bare -j that `cmake --build --parallel` gives.

if type cmake3 > /dev/null 2>&1 ; then
    CMAKE=cmake3
else
    CMAKE=cmake
fi

if [ "$1" = build ]; then
    JOBS=$(getconf _NPROCESSORS_ONLN 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 2)
    exec ${CMAKE} --build _build/cmake --parallel "$JOBS"
fi

mkdir -p _build/cmake
cd _build/cmake

${CMAKE} "$@" ../../c_src || exit 1

echo done.
