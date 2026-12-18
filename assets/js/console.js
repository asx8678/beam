const root = document.documentElement
function preference(key, value) {
  root.dataset[key] = value
  try { localStorage.setItem('beam.' + key, value) } catch {}
}

document.addEventListener('click', event => {
  if (event.target.closest('[data-theme-toggle]')) {
    preference('theme', root.dataset.theme === 'light' ? 'dark' : 'light')
  }
})

export const ConsoleShell = {
  mounted() {
    const dialog = this.el.querySelector('dialog')
    const query = dialog.querySelector('input')
    const media = matchMedia('(max-width: 860px)')
    const sidebar = this.el.querySelector('#side-nav')
    const menuTrigger = this.el.querySelector('.app-bar [data-menu]')
    const appBar = this.el.querySelector('.app-bar')
    const main = document.getElementById('main-content')
    const isOpen = () => this.el.classList.contains('open')
    const menu = open => {
      this.el.classList.toggle('open', open)
      menuTrigger.setAttribute('aria-expanded', String(open))
      main.inert = appBar.inert = open
      if (open) sidebar.querySelector('.wordmark a').focus()
      else if (media.matches) menuTrigger.focus()
    }

    const results = () => [...dialog.querySelectorAll('a:not([hidden])')]
    const filter = () => {
      const term = query.value.toLowerCase().trim()
      for (const link of dialog.querySelectorAll('a')) {
        link.hidden = !link.textContent.toLowerCase().includes(term)
      }
      dialog.querySelector('p').hidden = results().length > 0
    }
    const search = () => {
      if (isOpen()) menu(false)
      query.value = ''
      filter()
      dialog.showModal()
      query.focus()
    }
    this.controller = new AbortController()
    const opts = { signal: this.controller.signal }
    media.addEventListener('change', () => { if (isOpen()) menu(false) }, opts)
    query.addEventListener('input', filter, opts)
    dialog.addEventListener('click', event => {
      if (event.target !== dialog) return
      const box = dialog.getBoundingClientRect()
      if (event.clientX < box.left || event.clientX > box.right ||
          event.clientY < box.top || event.clientY > box.bottom) dialog.close()
    }, opts)
    this.el.addEventListener('click', e => {
      if (e.target.closest('[data-find]')) search()
      if (e.target.closest('[data-menu]')) menu(!isOpen())
      if (e.target.closest('[data-collapse]')) {
        preference('compact', String(root.dataset.compact !== 'true'))
        this.updated()
      }
      if (e.target.closest('a')) {
        if (dialog.open) dialog.close()
        if (isOpen()) menu(false)
      }
    }, opts)
    document.addEventListener('keydown', e => {
      if (e.defaultPrevented || e.isComposing) return
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k' && !document.querySelector('[aria-modal=true]')) {
        e.preventDefault()
        if (dialog.open) dialog.close()
        else search()
      } else if (e.key === 'Escape' && isOpen()) {
        menu(false)
      } else if (dialog.open && e.key === 'Enter' && e.target === query) {
        e.preventDefault()
        results()[0]?.click()
      } else if (dialog.open && ['ArrowUp', 'ArrowDown'].includes(e.key)) {
        e.preventDefault()
        const items = [query, ...results()]
        const i = Math.max(0, items.indexOf(e.target))
        items[(i + (e.key === 'ArrowUp' ? -1 : 1) + items.length) % items.length].focus()
      }
    }, opts)
    this.refreshMenu = () => { if (dialog.open) filter() }
    this.updated()
  },
  updated() {
    this.refreshMenu()
    this.el.querySelector('[data-collapse]').setAttribute('aria-label', root.dataset.compact === 'true' ? 'Expand sidebar' : 'Collapse sidebar')
    this.el.querySelector('[data-shortcut]').textContent = /Mac|iPhone|iPad/.test(navigator.platform) ? '⌘ K' : 'Ctrl K'
  },
  destroyed() {
    this.controller.abort()
    document.getElementById('main-content')?.removeAttribute('inert')
  }
}

// Keep the sticky section index aligned with the content, including LiveView patches.
export const SectionLinks = {
  mounted() {
    this.sync = () => {
      if (this.frame) return
      this.frame = requestAnimationFrame(() => {
        this.frame = null
        const bottom = this.el.getBoundingClientRect().bottom
        // Allow the gap left by the document scroll padding and section margins.
        const edge = bottom + 36
        const links = [...this.el.querySelectorAll('a[href^="#"]')]
        const sections = links.map(link => document.getElementById(link.hash.slice(1)))
        const end = window.scrollY > 0 && window.scrollY + innerHeight >= document.documentElement.scrollHeight - 2
        const current = sections.findLastIndex(section => section && section.getBoundingClientRect().top <= edge)
        const target = links.findIndex(link => link.hash === location.hash)
        // Short pages and the last few sections may not scroll up to the sticky bar.
        let selected = Math.max(0, current)
        if (end) selected = sections.findLastIndex(Boolean)
        if ((end || current < 0) && sections[target]?.getBoundingClientRect().top >= bottom - 1) {
          selected = target
        }
        links.forEach((link, i) => {
          if (i === selected) {
            if (!link.hasAttribute('aria-current')) {
              link.setAttribute('aria-current', 'location')
              if (this.el.scrollWidth > this.el.clientWidth) {
                this.el.scrollLeft = link.offsetLeft - (this.el.clientWidth - link.offsetWidth) / 2
              }
            }
          } else link.removeAttribute('aria-current')
        })
      })
    }
    this.controller = new AbortController()
    for (const event of ['scroll', 'resize', 'hashchange']) {
      window.addEventListener(event, this.sync, { passive: true, signal: this.controller.signal })
    }
    this.sync()
  },
  updated() { this.sync() },
  destroyed() {
    this.controller.abort()
    cancelAnimationFrame(this.frame)
  }
}

export const WorkflowCanvas = {
  mounted() {
    this.zoom = 1
    const viewport = this.el.querySelector('.dag-canvas')
    const surface = viewport.firstElementChild
    this.el.addEventListener('click', e => {
      const op = e.target.closest('[data-zoom]')?.dataset.zoom
      if (!op) return
      const fit = Math.min(1, (viewport.clientWidth - 28) / surface.offsetWidth, (innerHeight * 0.64) / surface.offsetHeight)
      const scale = op === 'fit' ? fit : op === 'reset' ? 1 : this.zoom + Number(op)
      this.zoom = Math.min(2, Math.max(0.1, scale))
      this.updated()
      if (op === 'fit' || op === 'reset') viewport.scrollTo(0, 0)
    })
    let pan
    viewport.addEventListener('pointerdown', e => {
      if (e.pointerType !== 'mouse' || e.button !== 0 || e.target.closest('a')) return
      pan = [e.clientX + viewport.scrollLeft, e.clientY + viewport.scrollTop]
      viewport.setPointerCapture(e.pointerId)
      e.preventDefault()
    })
    viewport.addEventListener('pointermove', e => { if (pan) viewport.scrollTo(pan[0] - e.clientX, pan[1] - e.clientY) })
    viewport.addEventListener('lostpointercapture', () => { pan = null })
  },
  updated() {
    this.el.querySelector('.dag-canvas > div').style.zoom = this.zoom
    this.el.querySelector('[data-zoom=reset]').textContent = Math.round(this.zoom * 100) + '%'
  }
}
