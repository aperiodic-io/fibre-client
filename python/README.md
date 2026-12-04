# precog (Python)

The client of a Precog service's HTTP door (`precog.py`): append, read, tail, own a stream,
fork it, delete, list, usage. One module over the standard library (Python 3.10 or later), and
the codec its `writer` encodes with, a shared library a wheel carries for its platform.
[The quickstart](https://github.com/aperiodic-io/precog-core/blob/main/docs/QUICKSTART.md#python) shows it with the other clients.

```python
import os
from precog import Precog

with Precog(os.environ["PRECOG_URL"], os.environ["PRECOG_KEY"]) as precog:
    precog.append("acme/hello", '{"content": "hello from Python"}')
    for page in precog.tail("acme/hello"):
        for event in page.events:
            print(event.body.decode())
```

It is not on PyPI yet: `pip install clients/python` builds a wheel here (it needs cargo).
