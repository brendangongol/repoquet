#### A compatibility group that was reviewed at finalize stays reviewed at load ####

skip_if_not_installed("arrow")
skip_if_not_installed("openxlsx")

#### Two synthetic databases share a key-like column: wide whole numbers in one (int64), decimals in the other.
alternate_key_fixture <- function() {
  fx <- new_repo_fixture()
  fx$reg <- file.path(fx$root, "registry.csv")
  fx$ts <- file.path(fx$root, "TableSchemas.xlsx")
  dir.create(file.path(fx$root, "ALPHA")); dir.create(file.path(fx$root, "BETA"))
  writeLines(c("KEY_X_ALT,VALUE", "1.5,a", "2.5,b", "3.5,c"), file.path(fx$root, "ALPHA", "a.csv"))
  writeLines(c("KEY_X_ALT,VALUE", "12345678901,a", "12345678902,b", "12345678903,c"),
             file.path(fx$root, "BETA", "b.csv"))
  fx$mdt <- data.frame(Database = c("ALPHA", "BETA"), MDBDir = c("ALPHA", "BETA"), TableName = "Core",
                       Path = c("a.csv", "b.csv"), FileType = "csv", PartitionKey = "year",
                       PartitionValue = "2024")
  review <- file.path(fx$root, "review.xlsx")
  utils::capture.output(PrepareSchemaRegistry(
    fx$mdt, fx$root, file.path(fx$root, "observations.parquet"), review, n_workers = 1,
    SourceFingerprintMode = "none"))
  workbook <- openxlsx::loadWorkbook(review)
  decisions <- openxlsx::read.xlsx(review, sheet = "CompatibilityDecisions")
  openxlsx::writeData(workbook, "CompatibilityDecisions", rep("Ignore", nrow(decisions)),
                      startCol = match("Decision", names(decisions)), startRow = 2, colNames = FALSE)
  openxlsx::saveWorkbook(workbook, review, overwrite = TRUE)
  fx$decisions <- decisions
  utils::capture.output(fx$final <- FinalizeSchemaRegistry(review, fx$ts, strict = TRUE))
  fx
}

key_rows <- function(path) {
  rows <- data.table::as.data.table(openxlsx::read.xlsx(path, sheet = "TableSchemas"))
  rows[rows$Column == "KEY_X_ALT"][order(Database)]
}

strict_load <- function(fx, MDT = fx$mdt, completed = character(0)) {
  run_loader(fx, MDT, unique(MDT$Database), completed = completed, UseSchemaCatalog = TRUE,
             StrictSchemaValidation = TRUE)
}

test_that("an Ignore decision is honoured by finalize and by a strict load", {
  fx <- alternate_key_fixture(); on.exit(unlink(fx$root, recursive = TRUE))
  expect_identical(fx$decisions$Column, "KEY_X_ALT")
  before <- key_rows(fx$ts)
  expect_identical(before$CanonicalType, c("numeric", "int64"))
  expect_true(all(before$MergeReviewed))
  first <- strict_load(fx)
  expect_length(first$checkpoint, 2L)
  #### The load rewrites the catalog: the review is still recorded there, so the next run agrees too.
  after <- key_rows(fx$ts)
  expect_identical(after$CanonicalType, c("numeric", "int64"))
  expect_true(all(after$MergeReviewed))
  second <- strict_load(fx, completed = load_checkpoint(fx$cp))
  expect_length(second$checkpoint, 2L)
  expect_true(all(key_rows(fx$ts)$MergeReviewed))
  #### Rebuilding the catalog from the same sources also keeps the review.
  utils::capture.output(rebuilt <- BuildRepositoryCatalog(
    fx$mdt, MasterDBPath = fx$root, TableSchemaPath = fx$ts, SchemaRegistryPath = fx$reg,
    StrictSchemaValidation = TRUE, HarvestLabels = FALSE, LockRepository = FALSE))
  expect_true(all(rebuilt$table_schema[Column == "KEY_X_ALT"]$MergeReviewed))
})

test_that("a strict load still stops on a key nobody reviewed", {
  fx <- alternate_key_fixture(); on.exit(unlink(fx$root, recursive = TRUE))
  #### A table added after the review disagrees with the reviewed tables and is not in the catalog.
  dir.create(file.path(fx$root, "GAMMA"))
  writeLines(c("KEY_X_ALT,VALUE", "A1,a", "B2,b"), file.path(fx$root, "GAMMA", "g.csv"))
  added <- rbind(fx$mdt, data.frame(Database = "GAMMA", MDBDir = "GAMMA", TableName = "Core", Path = "g.csv",
                                    FileType = "csv", PartitionKey = "year", PartitionValue = "2024"))
  expect_error(strict_load(fx, MDT = added), "merge-key validation failed")
  expect_false(dir.exists(file.path(fx$pq, "GAMMA_Core")))
  #### The same catalog with the review removed fails as before.
  workbook <- openxlsx::loadWorkbook(fx$ts)
  catalog <- openxlsx::read.xlsx(fx$ts, sheet = "TableSchemas")
  openxlsx::writeData(workbook, "TableSchemas", rep(FALSE, nrow(catalog)),
                      startCol = match("MergeReviewed", names(catalog)), startRow = 2, colNames = FALSE)
  openxlsx::saveWorkbook(workbook, fx$ts, overwrite = TRUE)
  expect_error(strict_load(fx), "merge-key validation failed")
})

test_that("a review is carried only while the type it covered is unchanged", {
  existing <- data.table::data.table(
    Database = c("A", "B"), TableName = "Core", DuckDBTable = c("A_Core", "B_Core"), Column = "KEY_X_ALT",
    CanonicalType = c("numeric", "int64"), Role = "data", MergeGroup = NA_character_, MergeReviewed = TRUE,
    Source = "auto_approved")
  fresh <- existing[, .(Database, TableName, DuckDBTable, Column, CanonicalType, Role = "inferred",
                        Source = "catalog")]
  same <- merge_table_schema_catalog(data.table::copy(fresh), existing)
  expect_identical(same$MergeReviewed, c(TRUE, TRUE))
  expect_identical(same$Role, c("inferred", "inferred"))           # only the review state is carried
  expect_identical(nrow(ValidateSchemaMergeKeys(same, strict = TRUE)), 0L)
  changed <- data.table::copy(fresh); changed[Database == "B", CanonicalType := "character"]
  merged <- merge_table_schema_catalog(changed, existing)
  expect_identical(merged$MergeReviewed %in% TRUE, c(TRUE, FALSE))
  expect_error(utils::capture.output(ValidateSchemaMergeKeys(merged, strict = TRUE)),
               "merge-key validation failed")
  #### An approved merge group is carried the same way.
  grouped <- data.table::copy(existing)[, `:=`(CanonicalType = "character", MergeGroup = "ALL::KEY_X_ALT")]
  regrouped <- merge_table_schema_catalog(
    data.table::copy(fresh)[, CanonicalType := "character"], grouped)
  expect_identical(regrouped$MergeGroup, rep("ALL::KEY_X_ALT", 2))
  #### A catalog with no review columns carries nothing and still validates strictly.
  bare <- existing[, .(Database, TableName, DuckDBTable, Column, CanonicalType, Role, Source)]
  plain <- merge_table_schema_catalog(data.table::copy(fresh), bare)
  expect_error(utils::capture.output(ValidateSchemaMergeKeys(plain, strict = TRUE)),
               "merge-key validation failed")
})
