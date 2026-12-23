# ============================================================
# Storage 模块（header-only）
# ============================================================
add_library(storage INTERFACE)
target_include_directories(storage INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# 测试
add_subdirectory(tests)
