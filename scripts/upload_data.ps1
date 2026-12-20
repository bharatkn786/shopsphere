
# Local folder containing the six CSV files
$sourceRoot = Join-Path (Split-Path $PSScriptRoot -Parent) "data\batch_01"

# Databricks Unity Catalog volume location
$volumeRoot = "dbfs:/Volumes/workspace/bronze/shopsphere_files"

# Dataset folders
$folders = @(
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
    "returns"
)

foreach ($folder in $folders) {

    $sourceFile = Join-Path $sourceRoot "$folder.csv"
    $targetFolder = "$volumeRoot/$folder"
    $targetFile = "$targetFolder/$folder.csv"

    if (!(Test-Path $sourceFile)) {
        Write-Host "File not found: $sourceFile" -ForegroundColor Red
        continue
    }

    # Create destination folder
    databricks fs mkdir $targetFolder

    if ($LASTEXITCODE -ne 0) {
        Write-Host "Could not create folder: $folder" -ForegroundColor Red
        exit 1
    }

    # Upload CSV
    databricks fs cp $sourceFile $targetFile --overwrite

    if ($LASTEXITCODE -eq 0) {
        Write-Host "Uploaded: $folder.csv" -ForegroundColor Green
    }
    else {
        Write-Host "Upload failed: $folder.csv" -ForegroundColor Red
        exit 1
    }
}

Write-Host "`nUpload process completed!" -ForegroundColor Green
