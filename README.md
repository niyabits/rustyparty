# Rusty Party 🦀

Rusty Party is a CLI tool to send files across networks.

## Usage
```
cargo run -- --help
```

## Example
### Sending a Single File 


### Architecture
Format of the request sent over the network socket:

```
[u16 name_length]
[file name_bytes; (UTF-8)]
[u64 file_size; big-endian]
[file bytes...]
```

The format uses length-prefixing and sends the name of the file followed by the files bytes.

