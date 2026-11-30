Client and Activity Stream polling yields to asyncio between empty pages, including when the caller sets a zero wait.
Stream reads return only Records and resume after the last Record across empty pages.
