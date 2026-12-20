cmake_minimum_required(VERSION 3.5)

set(TARGET_NAME duckdb_query_flow)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD
    "17"
    CACHE STRING "C++ standard to enforce")
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(FRONTEND_DIR ${CMAKE_CURRENT_SOURCE_DIR}/frontend)
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
set(FLOW_HTML_TEMPLATE_INC ${GENERATED_DIR}/flow_html_template.inc)

add_custom_command(
  OUTPUT ${FLOW_HTML_TEMPLATE_INC}
  COMMAND
    ${CMAKE_COMMAND} -DHTML_FILE=${FRONTEND_DIR}/index.html
    -DCSS_FILE=${FRONTEND_DIR}/styles.css -DJS_FILE=${FRONTEND_DIR}/app.js
    -DOUTPUT_FILE=${FLOW_HTML_TEMPLATE_INC} -P
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/embed_frontend.cmake
  DEPENDS ${FRONTEND_DIR}/index.html ${FRONTEND_DIR}/styles.css
          ${FRONTEND_DIR}/app.js
          ${CMAKE_CURRENT_SOURCE_DIR}/cmake/embed_frontend.cmake
  COMMENT "Embedding frontend assets into flow_html_template.inc"
  VERBATIM)

add_custom_target(${TARGET_NAME}_frontend DEPENDS ${FLOW_HTML_TEMPLATE_INC})

# The live dashboard serves HTTP with the cpp-httplib DuckDB bundles
include_directories(src/include ${GENERATED_DIR}
                    ${CMAKE_CURRENT_SOURCE_DIR}/duckdb/third_party/httplib)

set(EXTENSION_SOURCES
    src/duckdb_query_flow_extension.cpp
    src/flow_client_state.cpp
    src/flow_config.cpp
    src/flow_export.cpp
    src/flow_functions.cpp
    src/flow_history.cpp
    src/flow_html_template.cpp
    src/flow_plan.cpp
    src/flow_profiler_renderer.cpp
    src/flow_progress.cpp
    src/flow_sampler.cpp
    src/flow_stage.cpp
    src/flow_tap.cpp
    src/flow_thread_tracker.cpp
    src/flow_ui.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

if(TARGET ${EXTENSION_NAME})
  add_dependencies(${EXTENSION_NAME} ${TARGET_NAME}_frontend)
endif()
if(TARGET ${LOADABLE_EXTENSION_NAME})
  add_dependencies(${LOADABLE_EXTENSION_NAME} ${TARGET_NAME}_frontend)
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
