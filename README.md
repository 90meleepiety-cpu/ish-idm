# Relay

A standalone download manager for direct HTTP and HTTPS links. The Python service opens a local dashboard in your default browser. No IDM software or third-party runtime packages are required.

## Windows quick start

1. Extract the entire ZIP. Install Python 3.12 with its Windows launcher if needed.
2. Double-click Start.cmd. Keep the console open and run only one copy.
3. Choose Add links. Paste one direct file link per line. Optionally set a local start time and a speed cap per file. The queue runs oldest first.
4. Find results in Downloads/Relay under your home folder. Close the console to exit. After a restart, resume interrupted downloads from Paused.

On other systems run `python3 relay.py` with Python 3.10 or later. The destination can be changed with the RELAY_HOME environment variable before launch. Use a local filesystem supporting hard links, such as NTFS, and allow twice the file size for temporary assembly.

## How it works

One to eight simultaneous jobs, up to four ranges per job, automatic retries, status and file filters, search, persistent history, pause and resume. Servers must support ranges and a strong ETag for partial reuse. Otherwise resuming starts over. Scheduled jobs need the service running. Speed limits are approximate and apply after initial buffering.

Only download files you trust. Queue metadata includes full URLs in .partial/queue.json. Remove an entry to clear it and its partial files. Finished files stay on disk. No browser interception, authenticated cookies, streaming media extraction, FTP or website mirroring.

## Development

Run `python -m unittest -v` to test against a local HTTP fixture. The Build Relay workflow tests and packages the app on Windows. Download Relay-Windows from a successful Actions run and extract Relay.exe.

Local Windows build with Python installed:

    py -m pip install pyinstaller
    py -m PyInstaller --onefile --name Relay --add-data "index.html:." relay.py

The executable will be in dist.
