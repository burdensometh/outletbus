$ErrorActionPreference = 'Stop'
$root = Join-Path $PSScriptRoot '..\var-demo'
go run ./cmd/outletbus -listen 127.0.0.1:18087 -data $root
