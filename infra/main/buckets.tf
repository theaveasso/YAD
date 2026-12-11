resource "aws_s3_bucket" "snapshots" {
  bucket        = "yad-snapshots"
  force_destroy = true
}
