# Favicon

A smiling little hard drive — the host node, happy because it's earning.

![favicon](favicon.svg)

## Design notes

- **Face**: two blue eyes and a smile on a rounded drive enclosure, drawn to
  match the dashboard's dark palette (`#161b22` card on `#58a6ff` accent).
- **LED**: the green dot in the top-right corner echoes the dashboard's
  `LIVE` status chip (`#3fb950`).
- **Embedding**: the SVG is inlined into `page.html` as a data-URI
  `<link rel="icon">`, so the dashboard stays a single self-contained page —
  no extra HTTP request, no external asset, works from the file system or any
  port without path juggling. This file exists as the editable source.

## Changing it

Edit `favicon.svg`, then regenerate the data URI and swap it into the
`<head>` of `page.html`:

```bash
python3 -c "print('data:image/svg+xml,' + open('favicon.svg').read().replace('\n',''))"
```
