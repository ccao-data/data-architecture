library(aws.s3)
library(dplyr)
library(purrr)
library(stringr)

################################################################################
# This is static data and this script does not need to be re-run unless the data
# is no longer available in the Data Department's raw S3 bucket.
################################################################################

# This script retrieves raw unconverted legacy appeals from the CCAO's O Drive.
AWS_S3_RAW_BUCKET <- Sys.getenv("AWS_S3_RAW_BUCKET")
output_bucket <- file.path(AWS_S3_RAW_BUCKET, "ccao", "unconverted_appeals")

list.files(
  "O:/CCAODATA/data/unconverted appeals",
  pattern = "Y[0-9]+\\.txt$",
  full.names = TRUE
) %>%
  walk(\(appeal_file) {
    aws.s3::put_object(
      file = appeal_file,
      object = file.path(
        output_bucket,
        str_extract(basename(appeal_file), "[0-9]+"),
        basename(appeal_file)
      ),
      multipart = TRUE
    )
  }, .progress = TRUE)
