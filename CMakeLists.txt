# Bidirectional shared-page link on Linux; knows nothing about payloads.
target_include_directories(xr PUBLIC "${CMAKE_CURRENT_LIST_DIR}")

# The page transport and its Linux binding.
target_link_libraries(xr PUBLIC shared_page_xr)
