# Rusty Party

Rusty Party is a CLI tool to send files across networks.

A receiver can receive files from multiple addresses. 
The default folder in which the files are received is `recv/` in the current working directory. 
The default receiving folder can be changed using the `--recv-folder-path` flag. 
If the folder is not present it will be created. 

Each sender opens a new TCP Connection. By default, 4 concurrent TCP connections are allowed at a time. 
The limit is easily changeable by using the `--max-concurrent-recvs` flag.

The tool creates hidden partial files during the transfer to ensure that interruptions do not leave behind incomplete files. 
In the case of two receivers sending multiple files with the same name, 
the file that is last to finish receiving overwrites the existing files.

Each operation has a 10 second timeout. The files are transferred in 64 KiB chunks, and each chunk follows a 10 second timeout. 
The program can be interrupted using `ctrl+c`. On interruption, the program tries to finish the transfer in 30 seconds, after 30 seconds the transfers are shutdown.

The file transfer progress is indicated by progress bars.

For the receives, the progress bar disappear after a file has been received and is replaced by success message.

For the sends, the progress bar is persisted. 
The tool does not do acks and hence it is not possible to know if a send has succeeded, 
although the bytes written to the network are showed by the progress bar.

## Usage
Start receiving files:
```bash
rustyparty --recv
```

Send files:
```bash
rustyparty --send <FILENAME>
```

To view other options:
```bash
rustyparty --help
```

## Protocol
Format of the request sent over the network socket:

```
[u16 name_length]
[file name_bytes; (UTF-8)]
[u64 file_size; big-endian]
[file bytes...]
```

The format uses length-prefixing and sends the name of the file followed by the files' bytes.

## Demo
https://github.com/user-attachments/assets/672dbb93-5a55-4641-948b-2992cb2b9d24
