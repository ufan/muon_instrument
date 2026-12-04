cmake_minimum_required(VERSION 3.20)
project(muon_third_party_libhv VERSION 1.3.4 LANGUAGES C CXX)

include(CheckIncludeFile)
include(CheckSymbolExists)
include(CheckLibraryExists)

set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_C_COMPILER_ID STREQUAL "GNU")
  set(CMAKE_C_EXTENSIONS ON)
endif()
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Out-of-tree feature checks matching upstream hconfig.h.in (zero in-source writes).
macro(_hv_check_header hdr var)
  check_include_file("${hdr}" ${var})
  if(${var})
    set(${var} 1)
  else()
    set(${var} 0)
  endif()
endmacro()

macro(_hv_check_func fn hdr var)
  check_symbol_exists("${fn}" "${hdr}" ${var})
  if(${var})
    set(${var} 1)
  else()
    set(${var} 0)
  endif()
endmacro()

_hv_check_header("stdbool.h" HAVE_STDBOOL_H)
_hv_check_header("stdint.h" HAVE_STDINT_H)
_hv_check_header("stdatomic.h" HAVE_STDATOMIC_H)
_hv_check_header("sys/types.h" HAVE_SYS_TYPES_H)
_hv_check_header("sys/stat.h" HAVE_SYS_STAT_H)
_hv_check_header("sys/time.h" HAVE_SYS_TIME_H)
_hv_check_header("fcntl.h" HAVE_FCNTL_H)
_hv_check_header("pthread.h" HAVE_PTHREAD_H)
_hv_check_header("endian.h" HAVE_ENDIAN_H)
_hv_check_header("sys/endian.h" HAVE_SYS_ENDIAN_H)

set(CMAKE_REQUIRED_LIBRARIES "-pthread")
set(CMAKE_REQUIRED_DEFINITIONS "-D_GNU_SOURCE")
_hv_check_func("gettid" "unistd.h" HAVE_GETTID)
_hv_check_func("strlcpy" "string.h" HAVE_STRLCPY)
_hv_check_func("strlcat" "string.h" HAVE_STRLCAT)
_hv_check_func("clock_gettime" "time.h" HAVE_CLOCK_GETTIME)
_hv_check_func("gettimeofday" "sys/time.h" HAVE_GETTIMEOFDAY)
_hv_check_func("pthread_spin_lock" "pthread.h" HAVE_PTHREAD_SPIN_LOCK)
_hv_check_func("pthread_mutex_timedlock" "pthread.h" HAVE_PTHREAD_MUTEX_TIMEDLOCK)
_hv_check_func("sem_timedwait" "semaphore.h" HAVE_SEM_TIMEDWAIT)
_hv_check_func("pipe" "unistd.h" HAVE_PIPE)
_hv_check_func("socketpair" "sys/socket.h" HAVE_SOCKETPAIR)
_hv_check_func("eventfd" "sys/eventfd.h" HAVE_EVENTFD)
_hv_check_func("setproctitle" "unistd.h" HAVE_SETPROCTITLE)

set(_HV_GEN_INC "${CMAKE_CURRENT_BINARY_DIR}/include")
set(_HV_GEN_HV "${_HV_GEN_INC}/hv")
file(MAKE_DIRECTORY "${_HV_GEN_HV}")

# Generate hconfig.h strictly out-of-tree.
configure_file(
  "${CMAKE_CURRENT_SOURCE_DIR}/hconfig.h.in"
  "${_HV_GEN_HV}/hconfig.h"
  @ONLY
)

set(_HV_PUBLIC_HEADERS
  hv.h
  hexport.h
  base/hplatform.h base/hdef.h base/hatomic.h base/herr.h base/htime.h base/hmath.h
  base/hbase.h base/hversion.h base/hsysinfo.h base/hproc.h base/hthread.h base/hmutex.h
  base/hsocket.h base/hlog.h base/hbuf.h base/hmain.h base/hendian.h
  ssl/hssl.h
  event/hloop.h event/nlog.h event/hdns.h
  util/base64.h util/md5.h util/sha1.h
  cpputil/hmap.h cpputil/hstring.h cpputil/hfile.h cpputil/hpath.h cpputil/hdir.h
  cpputil/hurl.h cpputil/hscope.h cpputil/hthreadpool.h cpputil/hasync.h
  cpputil/hobjectpool.h cpputil/ifconfig.h cpputil/iniparser.h cpputil/json.hpp
  cpputil/singleton.h cpputil/LRUCache.h cpputil/ThreadLocalStorage.h
  evpp/Buffer.h evpp/Channel.h evpp/Event.h evpp/EventLoop.h evpp/EventLoopThread.h
  evpp/EventLoopThreadPool.h evpp/Status.h evpp/TcpClient.h evpp/TcpServer.h
  evpp/UdpClient.h evpp/UdpServer.h evpp/TLVMessage.h evpp/TLVChannel.h
  evpp/TLVClient.h evpp/TLVServer.h
  http/httpdef.h http/wsdef.h http/http_content.h http/HttpMessage.h
  http/HttpParser.h http/WebSocketParser.h http/WebSocketChannel.h
  http/server/HttpServer.h http/server/HttpService.h http/server/HttpContext.h
  http/server/HttpResponseWriter.h http/server/WebSocketServer.h
)

foreach(_hdr IN LISTS _HV_PUBLIC_HEADERS)
  configure_file("${CMAKE_CURRENT_SOURCE_DIR}/${_hdr}" "${_HV_GEN_HV}/${_hdr}" COPYONLY)
  get_filename_component(_base "${_hdr}" NAME)
  configure_file("${CMAKE_CURRENT_SOURCE_DIR}/${_hdr}" "${_HV_GEN_HV}/${_base}" COPYONLY)
endforeach()

set(_HV_SRCDIRS base ssl event util cpputil evpp http http/server)
set(_HV_SRCS "")
foreach(_dir IN LISTS _HV_SRCDIRS)
  file(GLOB _dir_c "${CMAKE_CURRENT_SOURCE_DIR}/${_dir}/*.c")
  file(GLOB _dir_cpp "${CMAKE_CURRENT_SOURCE_DIR}/${_dir}/*.cpp")
  list(APPEND _HV_SRCS ${_dir_c} ${_dir_cpp})
endforeach()

add_library(muon_hv_static STATIC ${_HV_SRCS})
target_compile_definitions(muon_hv_static
  PUBLIC
    HV_STATICLIB
  PRIVATE
    _GNU_SOURCE
)
target_include_directories(muon_hv_static
  PRIVATE
    "${_HV_GEN_HV}"
    "${CMAKE_CURRENT_SOURCE_DIR}"
    "${CMAKE_CURRENT_SOURCE_DIR}/base"
    "${CMAKE_CURRENT_SOURCE_DIR}/ssl"
    "${CMAKE_CURRENT_SOURCE_DIR}/event"
    "${CMAKE_CURRENT_SOURCE_DIR}/util"
    "${CMAKE_CURRENT_SOURCE_DIR}/cpputil"
    "${CMAKE_CURRENT_SOURCE_DIR}/evpp"
    "${CMAKE_CURRENT_SOURCE_DIR}/http"
    "${CMAKE_CURRENT_SOURCE_DIR}/http/server"
  SYSTEM INTERFACE
    "${_HV_GEN_INC}"
    "${_HV_GEN_HV}"
)
target_link_libraries(muon_hv_static PUBLIC pthread m dl)
