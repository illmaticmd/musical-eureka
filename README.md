# Musical Eureka: Automated Music Data Pipeline

An automated pipeline that collects my Spotify listening history, enriches it with
MusicBrainz metadata, and loads it into Google BigQuery for analysis and dashboards.

## How it works
1. **Extract:** GitHub Actions runs every hour and pulls recently played tracks from the Spotify API.
2. **Enrich:** Looks up artist and genre data from the MusicBrainz API.
3. **Load:** Writes the data into Google BigQuery.
4. **Visualize:** Looker Studio (Data Studio) dashboard built on the BigQuery tables. <img width="2396" height="1304" alt="image" src="https://github.com/user-attachments/assets/2d52ba89-c526-42b6-95b7-4c7b65cdff3f" />


## Tech stack
Python, Spotify API (spotipy), MusicBrainz API, Google BigQuery, Google Secret Manager,
GitHub Actions, Looker Studio

## Security
- **Secrets:** API credentials are stored in Google Secret Manager and read at runtime by a
  dedicated service account. No secrets are kept in this repository.
- **Least privilege:** The service account has only the roles the pipeline needs
  (BigQuery job user, data editor on one dataset, secret accessor on specific secrets).
  The workflow token is limited to read-only repo access.
- **Secret scanning:** Full commit history scanned with Gitleaks and TruffleHog (no leaks found).
  GitHub secret scanning and push protection are enabled.
- **Dependencies:** Dependabot monitors Python packages and GitHub Actions weekly.
- **Code scanning:** CodeQL runs on every push.
- **Incident:** Diagnosed and fixed an outage caused by a revoked OAuth token by issuing a
  new credential and rotating it in Secret Manager.

## Setup
Required environment variables (values are never committed):
`SPOTIPY_CLIENT_ID`, `SPOTIPY_CLIENT_SECRET`, `SPOTIPY_REDIRECT_URI`

## What I learned
After secret scanning, there were zero leaks.    

Use gitignore for secret files being commited (Secure Configuration), Secret Scanning for secrets already in the repo (Detective Control), and Push protection to protect keys
from potentially reaching github (Preventative Control).  
This is defense in depth in practice.  

  
Dependabot analyzes dependancies for security vulnerability and patches.
CodeQL analyzes code for security suggestions.
