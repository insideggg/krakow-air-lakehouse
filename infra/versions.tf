terraform {
  required_version = ">= 1.17"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 8.12"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "7.23.0"
    }
  }

  # state lives in a bucket
  backend "gcs" {
    prefix = "airledger"
  }
}

provider "google" {
  project = var.project_id
  region = var.region
}
