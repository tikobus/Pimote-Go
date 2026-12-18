function inspectPoint(x, y) {
  const elements = [];
  const hosts = [];
  let node = document.elementFromPoint(x, y);
  while (node?.shadowRoot) {
    const child = node.shadowRoot.elementFromPoint(x, y);
    if (!child || child === node) {
      break;
    }
    hosts.push(node);
    node = child;
  }
  while (node && elements.length < 24) {
    const { x, y, width, height } = node.getBoundingClientRect();
    const tag = node.localName;
    if (width && height) {
      let selector = '';
      for (let el = node; el; el = el.parentElement) {
        let part = el.localName;
        if (el.id) {
          part = '#' + CSS.escape(el.id);
        } else if (el.parentElement) {
          const siblings = Array.from(el.parentElement.children).filter((s) => s.localName === part);
          if (siblings.length > 1) {
            part += `:nth-of-type(${siblings.indexOf(el) + 1})`;
          }
        }
        selector = selector ? `${part} > ${selector}` : part;
        if (el.id || selector.length > 500) {
          break;
        }
      }
      let html = `<${tag}`;
      for (const attr of ['id', 'class', 'role', 'name', 'type', 'aria-label', 'data-testid', 'alt']) {
        const value = node.getAttribute(attr);
        if (value) {
          const escaped = value.slice(0, 150).replaceAll('&', '&amp;').replaceAll('"', '&quot;').replaceAll('<', '&lt;');
          html += ` ${attr}="${escaped}"`;
        }
      }
      html += '>';
      const text = tag !== 'textarea' && tag !== 'input' && 'innerText' in node && typeof node.innerText === 'string' ? node.innerText : '';
      const { display, font, color, margin, padding, gap } = getComputedStyle(node);
      const styles = { display, font: font.slice(0, 150), color, margin, padding, gap };
      elements.push({ selector: selector.slice(-600), text: text.slice(0, 240), tag, html, styles, x, y, width, height });
    }
    node = node.parentElement ?? hosts.pop() ?? null;
  }
  return { url: location.href.slice(0, 8192), title: document.title.slice(0, 500), scrollX, scrollY, elements };
}
