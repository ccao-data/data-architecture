library(dplyr)
library(lubridate)
library(RSocrata)
library(tictoc)
source("utils.R")

# This script retrieves raw mydec data from Illinois Department of Revenue.
# Specifically, it pulls the "PTAX-203 Additional PINs" asset, which is a
# supplement on top of the regular PTAX-203 asset. For the code that extracts
# the regular PTAX-203 asset, see the `sale-ptax_203.R` script.
AWS_S3_RAW_BUCKET <- Sys.getenv("AWS_S3_RAW_BUCKET")
output_bucket <- file.path(
  AWS_S3_RAW_BUCKET,
  "sale",
  "sale-ptax_203_additional_pins.R"
)

# Sales data is available from IDOR's API. We grab data for all years because
# we're not entirely sure how common updates for previous years are.
tic("Querying IDOR API")
sales <- read.socrata(
  "https://data.illinois.gov/resource/ay2h-5hx3.json",
  app_token = Sys.getenv("SOCRATA_APP_TOKEN")
)
toc()

sales %>%
  write_partitions_to_s3(
    s3_output_path = output_bucket,
    is_spatial = FALSE,
    overwrite = TRUE
  )
