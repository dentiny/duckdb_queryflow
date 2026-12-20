cmake_minimum_required(VERSION 3.5)

# Set extension name here
set(TARGET_NAME duckdb_query_flow)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD
    "17"
    CACHE STRING "C++ standard to enforce")
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include_directories(src/include)

set(EXTENSION_SOURCES
    src/duckdb_query_flow_extension.cpp
    src/flow_active_function.cpp
    src/flow_chunk_bytes.cpp
    src/flow_client_state.cpp
    src/flow_config.cpp
    src/flow_export_function.cpp
    src/flow_history.cpp
    src/flow_history_function.cpp
    src/flow_html_exporter.cpp
    src/flow_html_template.cpp
    src/flow_jsonl_writer.cpp
    src/flow_optimizer.cpp
    src/flow_plan.cpp
    src/flow_profiler_renderer.cpp
    src/flow_progress_display.cpp
    src/flow_progress_function.cpp
    src/flow_progress_line.cpp
    src/flow_sampler.cpp
    src/flow_snapshot.cpp
    src/flow_stage.cpp
    src/flow_status_function.cpp
    src/flow_tap_inserter.cpp
    src/flow_tap_operator.cpp
    src/flow_thread_cpu.cpp
    src/flow_thread_tracker.cpp
    src/time_utils.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
