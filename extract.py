import re
from typing import Any

from bs4 import BeautifulSoup, Tag

from config import (
    CHUNK_MAX_CHARS,
    MAX_BLOCKS,
    MAX_CHUNKS,
    MAX_CONTENT_CHARS,
    MAX_DESCRIPTION_CHARS,
    MAX_TITLE_CHARS,
    MIN_BLOCK_CHARS,
)

_NOISE_RE = re.compile(
    r"(cookie|consent|banner|advert|ads?\b|promo|subscribe|newsletter|"
    r"sidebar|menu\b|breadcrumb|pagination|share\b|social|comments?|"
    r"related|recommend|popup|modal|login|signup|footer|nav)",
    re.IGNORECASE,
)
_WS_RE = re.compile(r"[ \t]+")
_NL_RE = re.compile(r"\n{3,}")
_BLOCK_TAGS = frozenset({"h1", "h2", "h3", "h4", "h5", "h6", "p", "li", "blockquote", "pre", "td", "th"})
_NOISE_TAGS = frozenset({
    "script", "style", "noscript", "svg", "canvas", "iframe", "form", "input",
    "button", "select", "textarea", "template", "nav", "footer", "aside", "header",
})


def _clean(text: str) -> str:
    text = text.replace("\xa0", " ")
    text = _WS_RE.sub(" ", text)
    text = _NL_RE.sub("\n\n", text)
    lines: list[str] = []
    empty = False
    for line in text.splitlines():
        line = line.strip()
        if not line:
            if lines and not empty:
                lines.append("")
            empty = True
            continue
        empty = False
        lines.append(line)
    return "\n".join(lines).strip()


def _chunk(text: str) -> list[str]:
    if not text:
        return []
    parts = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
    chunks: list[str] = []
    current = ""

    for part in parts:
        if len(part) > CHUNK_MAX_CHARS:
            if current:
                chunks.append(current.strip())
                current = ""
            start = 0
            while start < len(part):
                end = min(start + CHUNK_MAX_CHARS, len(part))
                if end < len(part):
                    split_at = max(
                        part.rfind(". ", start, end),
                        part.rfind("! ", start, end),
                        part.rfind("? ", start, end),
                        part.rfind(" ", start, end),
                    )
                    if split_at > start + int(CHUNK_MAX_CHARS * 0.5):
                        end = split_at + 1
                piece = part[start:end].strip()
                if piece:
                    chunks.append(piece)
                    if len(chunks) >= MAX_CHUNKS:
                        return chunks[:MAX_CHUNKS]
                start = end
            continue

        candidate = f"{current}\n\n{part}".strip() if current else part
        if len(candidate) <= CHUNK_MAX_CHARS:
            current = candidate
        else:
            if current:
                chunks.append(current.strip())
                if len(chunks) >= MAX_CHUNKS:
                    return chunks[:MAX_CHUNKS]
            current = part

    if current:
        chunks.append(current.strip())
    return chunks[:MAX_CHUNKS]


def _metadata_value(value: object, maximum: int) -> str:
    return str(value).strip()[:maximum]


def _has_block_parent(element: Any, root: Any) -> bool:
    for parent in element.parents:
        if parent is root:
            return False
        if getattr(parent, "name", None) in _BLOCK_TAGS:
            return True
    return False


def _content_root(soup: BeautifulSoup) -> Tag:
    return soup.find("main") or soup.find("article") or soup.find(attrs={"role": "main"}) or soup.body or soup


def parse(html: str, url: str) -> dict[str, Any]:
    soup = BeautifulSoup(html, "html.parser")
    root = _content_root(soup)
    protected: set[int] = set()
    if root.name == "main" or root.get("role") == "main":
        # A page-wide navigation wrapper can also contain the primary content.
        protected = {id(parent) for parent in root.parents}
        protected.add(id(root))

    for tag in soup.find_all(True):
        if tag.name in _NOISE_TAGS:
            tag.decompose()
            continue
        if not tag.attrs or tag.name in {"main", "article", "body", "html", "[document]"} or id(tag) in protected:
            continue
        attrs_map = tag.attrs
        classes = attrs_map.get("class") or []
        if isinstance(classes, str):
            classes = [classes]
        attrs = " ".join(
            [
                " ".join(str(c) for c in classes),
                str(attrs_map.get("id", "") or ""),
                str(attrs_map.get("role", "") or ""),
                str(attrs_map.get("aria-label", "") or ""),
            ]
        ).strip()
        if attrs and _NOISE_RE.search(attrs):
            tag.decompose()

    title = ""
    title_tag = soup.title
    if title_tag and title_tag.string:
        title = _metadata_value(title_tag.string, MAX_TITLE_CHARS)
    if not title:
        og = soup.find("meta", attrs={"property": "og:title"})
        if og and og.get("content"):
            title = _metadata_value(og["content"], MAX_TITLE_CHARS)
    if not title:
        h1 = soup.find("h1")
        if h1:
            title = _metadata_value(h1.get_text(" ", strip=True), MAX_TITLE_CHARS)

    description = ""
    meta = soup.find("meta", attrs={"name": "description"}) or soup.find(
        "meta", attrs={"property": "og:description"}
    )
    if meta and meta.get("content"):
        description = _metadata_value(meta["content"], MAX_DESCRIPTION_CHARS)

    if root is not soup and root.parent is None:
        root = _content_root(soup)

    blocks: list[str] = []
    collected_chars = 0
    for el in root.descendants:
        if len(blocks) >= MAX_BLOCKS:
            break
        if not isinstance(el, Tag) or el.name not in _BLOCK_TAGS:
            continue
        if _has_block_parent(el, root):
            continue
        text = el.get_text(" ", strip=True)
        if len(text) < MIN_BLOCK_CHARS:
            continue
        if el.name.startswith("h"):
            block = f"{'#' * int(el.name[1])} {text}"
        elif el.name == "li":
            block = f"- {text}"
        elif el.name == "blockquote":
            block = f"> {text}"
        else:
            block = text
        remaining = MAX_CONTENT_CHARS - collected_chars
        if remaining <= 0:
            break
        blocks.append(block[:remaining].rstrip())
        collected_chars += len(blocks[-1])
        if collected_chars >= MAX_CONTENT_CHARS:
            break

    if collected_chars < 200:
        fallback = root.get_text("\n", strip=True)[:MAX_CONTENT_CHARS]
        if fallback:
            blocks = [fallback]

    deduped: list[str] = []
    for block in blocks:
        if not deduped or deduped[-1] != block:
            deduped.append(block)

    content = _clean("\n\n".join(deduped))[:MAX_CONTENT_CHARS]
    chunks: list[str] = []
    remaining = MAX_CONTENT_CHARS
    for piece in _chunk(content):
        chunk = piece[:remaining].rstrip()
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk) + 2  # Reserve the next paragraph separator.
        if remaining <= 0:
            break
    content = "\n\n".join(chunks)
    return {
        "url": url,
        "title": title,
        "description": description,
        "content": content,
        "chunks": [{"index": i + 1, "text": chunk} for i, chunk in enumerate(chunks)],
        "chunk_count": len(chunks),
    }
