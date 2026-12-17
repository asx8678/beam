// Zero-Node Phoenix LiveView client bundle (compiled with standalone Hex esbuild).
import "phoenix_html"
import { Socket } from "phoenix"
import { LiveSocket } from "phoenix_live_view"

// ---------------------------------------------------------------------------
// Shared DOM, Focus, Clipboard & Motion Utilities
// ---------------------------------------------------------------------------

const FOCUSABLE_SELECTOR = [
  'a[href]:not([tabindex="-1"])',
  'area[href]:not([tabindex="-1"])',
  'button:not([disabled]):not([tabindex="-1"])',
  'input:not([disabled]):not([type="hidden"]):not([tabindex="-1"])',
  'select:not([disabled]):not([tabindex="-1"])',
  'textarea:not([disabled]):not([tabindex="-1"])',
  'details > summary:first-of-type',
  '[tabindex]:not([tabindex="-1"])'
].join(", ")

function prefersReducedMotion() {
  return Boolean(
    window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches
  )
}

function isNarrowViewport() {
  return Boolean(window.matchMedia && window.matchMedia("(max-width: 1023px)").matches)
}

function isVisibleElement(el) {
  if (!el || el.hidden) return false
  const style = window.getComputedStyle(el)
  if (style.display === "none" || style.visibility === "hidden") return false
  return el.getClientRects().length > 0
}

function getFocusableElements(container) {
  if (!container) return []
  return Array.from(container.querySelectorAll(FOCUSABLE_SELECTOR)).filter(isVisibleElement)
}

function isEditableElement(el) {
  if (!el || !(el instanceof HTMLElement)) return false
  const tag = el.tagName
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || el.isContentEditable
}

function focusFirstInside(container, fallbackToContainer = true) {
  if (!container) return

  const explicit = container.querySelector("[data-autofocus]")
  if (explicit instanceof HTMLElement && isVisibleElement(explicit)) {
    explicit.focus()
    return
  }

  const focusables = getFocusableElements(container)
  if (focusables.length > 0) {
    focusables[0].focus()
    return
  }

  if (fallbackToContainer) {
    if (!container.hasAttribute("tabindex")) {
      container.setAttribute("tabindex", "-1")
    }
    container.focus()
  }
}

function trapTabKey(event, container) {
  if (event.key !== "Tab") return

  const focusables = getFocusableElements(container)
  if (focusables.length === 0) {
    event.preventDefault()
    if (!container.hasAttribute("tabindex")) {
      container.setAttribute("tabindex", "-1")
    }
    container.focus()
    return
  }

  const first = focusables[0]
  const last = focusables[focusables.length - 1]
  const active = document.activeElement

  if (event.shiftKey) {
    if (active === first || !container.contains(active)) {
      event.preventDefault()
      last.focus()
    }
  } else if (active === last || !container.contains(active)) {
    event.preventDefault()
    first.focus()
  }
}

function getClipboardAnnouncer() {
  let region = document.getElementById("beam-clipboard-announcer")
  if (!region) {
    region = document.createElement("span")
    region.id = "beam-clipboard-announcer"
    region.setAttribute("role", "status")
    region.setAttribute("aria-live", "polite")
    region.setAttribute("aria-atomic", "true")
    region.className = "sr-only"
    document.body.appendChild(region)
  }
  return region
}

function announcePolite(message) {
  const region = getClipboardAnnouncer()
  region.textContent = ""
  window.requestAnimationFrame(() => {
    region.textContent = message
  })
}

async function copyTextToClipboard(text) {
  if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
    try {
      await navigator.clipboard.writeText(text)
      return true
    } catch (_err) {
      // Fall through to legacy textarea copy fallback
    }
  }

  const textarea = document.createElement("textarea")
  textarea.value = text
  textarea.setAttribute("readonly", "")
  textarea.style.position = "fixed"
  textarea.style.top = "-9999px"
  textarea.style.left = "-9999px"
  textarea.style.opacity = "0"
  document.body.appendChild(textarea)

  const prevFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null
  textarea.select()
  textarea.setSelectionRange(0, text.length)

  let ok = false
  try {
    ok = document.execCommand("copy")
  } catch (_err) {
    ok = false
  }

  document.body.removeChild(textarea)
  if (prevFocus && prevFocus.isConnected) {
    prevFocus.focus()
  }
  return ok
}

function setCopiedFeedback(button, copiedLabel, announcement) {
  const labelTarget = button.querySelector("[data-copy-label]") || button

  if (button._copyOriginalLabel === undefined) {
    button._copyOriginalLabel = labelTarget.textContent
  }
  if (button._copyOriginalAria === undefined) {
    button._copyOriginalAria = button.getAttribute("aria-label")
  }

  if (button._copyResetTimer) {
    window.clearTimeout(button._copyResetTimer)
  }

  button.dataset.copied = "true"
  labelTarget.textContent = copiedLabel
  button.setAttribute("aria-label", copiedLabel)

  const localLive = button.querySelector("[data-copy-live]")
  if (localLive) {
    localLive.textContent = announcement
  }
  announcePolite(announcement)

  button._copyResetTimer = window.setTimeout(() => {
    button.removeAttribute("data-copied")
    const currentLabelTarget = button.querySelector("[data-copy-label]") || button
    if (button._copyOriginalLabel !== undefined) {
      currentLabelTarget.textContent = button._copyOriginalLabel
    }
    if (button._copyOriginalAria) {
      button.setAttribute("aria-label", button._copyOriginalAria)
    } else {
      button.removeAttribute("aria-label")
    }
    if (localLive) {
      localLive.textContent = ""
    }
    button._copyResetTimer = null
  }, 1800)
}

function formatCountdown(remainingSeconds, suffix, expiredLabel) {
  if (remainingSeconds <= 0) return expiredLabel

  const mins = Math.floor(remainingSeconds / 60)
  const secs = remainingSeconds % 60
  if (mins > 0) {
    return `${mins}m ${String(secs).padStart(2, "0")}s${suffix}`
  }
  return `${secs}s${suffix}`
}

// ---------------------------------------------------------------------------
// Phoenix LiveView Hooks
// ---------------------------------------------------------------------------

const Hooks = {
  CopyToClipboard: {
    mounted() {
      const labelTarget = this.el.querySelector("[data-copy-label]") || this.el
      this.el._copyOriginalLabel = labelTarget.textContent
      this.el._copyOriginalAria = this.el.getAttribute("aria-label")

      this._onClick = async (event) => {
        event.preventDefault()
        const text = this.el.dataset.copyText || ""
        if (!text) return

        const copied = await copyTextToClipboard(text)
        if (!copied) return

        const copiedLabel = this.el.dataset.copiedLabel || "Copied"
        const announcement = this.el.dataset.copiedAnnouncement || "Copied to clipboard"
        setCopiedFeedback(this.el, copiedLabel, announcement)
      }

      this.el.addEventListener("click", this._onClick)
    },

    updated() {
      if (this.el.dataset.copied !== "true") {
        const labelTarget = this.el.querySelector("[data-copy-label]") || this.el
        this.el._copyOriginalLabel = labelTarget.textContent
        this.el._copyOriginalAria = this.el.getAttribute("aria-label")
      }
    },

    destroyed() {
      if (this._onClick) {
        this.el.removeEventListener("click", this._onClick)
      }
      if (this.el._copyResetTimer) {
        window.clearTimeout(this.el._copyResetTimer)
        this.el._copyResetTimer = null
      }
    }
  },

  FocusModal: {
    mounted() {
      this._opener =
        document.activeElement instanceof HTMLElement ? document.activeElement : null

      this._rafId = window.requestAnimationFrame(() => {
        focusFirstInside(this.el, true)
      })

      this._onKeydown = (event) => {
        if (event.key === "Escape") {
          event.preventDefault()
          const closeEvent = this.el.dataset.closeEvent
          if (closeEvent) {
            this.pushEvent(closeEvent, {})
          } else {
            const closeBtn = this.el.querySelector("[data-modal-close]")
            if (closeBtn instanceof HTMLElement) {
              closeBtn.click()
            }
          }
          return
        }

        if (event.key === "Tab") {
          trapTabKey(event, this.el)
        }
      }

      document.addEventListener("keydown", this._onKeydown)
    },

    destroyed() {
      if (this._rafId) {
        window.cancelAnimationFrame(this._rafId)
      }
      if (this._onKeydown) {
        document.removeEventListener("keydown", this._onKeydown)
      }
      const opener = this._opener
      if (opener && opener.isConnected && typeof opener.focus === "function") {
        window.requestAnimationFrame(() => {
          if (opener.isConnected) opener.focus()
        })
      }
    }
  },

  FocusDrawer: {
    mounted() {
      this._opener =
        document.activeElement instanceof HTMLElement ? document.activeElement : null
      this._lastTaskId = this.el.dataset.drawerTaskId || ""

      const shouldFocus =
        isNarrowViewport() ||
        this.el.dataset.autofocusDrawer === "true" ||
        this.el.dataset.trapFocus === "true"

      if (shouldFocus) {
        this._rafId = window.requestAnimationFrame(() => {
          const closeBtn = this.el.querySelector("[data-drawer-close]")
          if (this.el.querySelector("[data-autofocus]")) {
            focusFirstInside(this.el, true)
          } else if (closeBtn instanceof HTMLElement && isVisibleElement(closeBtn)) {
            closeBtn.focus()
          } else {
            focusFirstInside(this.el, true)
          }
        })
      }

      this._onKeydown = (event) => {
        if (event.key === "Escape") {
          if (isEditableElement(document.activeElement)) {
            return
          }

          event.preventDefault()
          const closeBtn = this.el.querySelector("[data-drawer-close]")
          if (closeBtn instanceof HTMLElement) {
            closeBtn.click()
          } else if (this.el.dataset.closeEvent) {
            this.pushEvent(this.el.dataset.closeEvent, {})
          }
          return
        }

        if (
          event.key === "Tab" &&
          (isNarrowViewport() || this.el.dataset.trapFocus === "true")
        ) {
          trapTabKey(event, this.el)
        }
      }

      document.addEventListener("keydown", this._onKeydown)
    },

    updated() {
      const nextTaskId = this.el.dataset.drawerTaskId || ""
      if (nextTaskId && nextTaskId !== this._lastTaskId) {
        this._lastTaskId = nextTaskId
        if (isNarrowViewport()) {
          window.requestAnimationFrame(() => {
            const closeBtn = this.el.querySelector("[data-drawer-close]")
            if (closeBtn instanceof HTMLElement && isVisibleElement(closeBtn)) {
              closeBtn.focus()
            } else {
              focusFirstInside(this.el, true)
            }
          })
        }
      }
    },

    destroyed() {
      if (this._rafId) {
        window.cancelAnimationFrame(this._rafId)
      }
      if (this._onKeydown) {
        document.removeEventListener("keydown", this._onKeydown)
      }
      const opener = this._opener
      if (
        opener &&
        opener.isConnected &&
        typeof opener.focus === "function" &&
        !isEditableElement(document.activeElement)
      ) {
        window.requestAnimationFrame(() => {
          if (opener.isConnected && !isEditableElement(document.activeElement)) {
            opener.focus()
          }
        })
      }
    }
  },

  CountdownTimer: {
    mounted() {
      this._timerId = null
      this._hadPositive = false
      this._notifiedExpired = false
      this._startTimer()
    },

    updated() {
      const nextExpiresAt = this.el.dataset.expiresAt || ""
      if (nextExpiresAt !== this._expiresAtRaw) {
        this._clearTimer()
        this._hadPositive = false
        this._notifiedExpired = false
        this._startTimer()
      } else {
        this._renderRemaining()
      }
    },

    destroyed() {
      this._clearTimer()
    },

    _clearTimer() {
      if (this._timerId) {
        window.clearInterval(this._timerId)
        this._timerId = null
      }
    },

    _startTimer() {
      this._expiresAtRaw = this.el.dataset.expiresAt || ""
      const parsedMs = Date.parse(this._expiresAtRaw)
      if (!Number.isFinite(parsedMs)) {
        return
      }

      this._expiresMs = parsedMs
      const initialRemaining = this._renderRemaining()

      if (initialRemaining > 0) {
        this._hadPositive = true
        this._timerId = window.setInterval(() => {
          const remaining = this._renderRemaining()
          if (remaining <= 0) {
            this._clearTimer()
            if (this._hadPositive && !this._notifiedExpired) {
              this._notifiedExpired = true
              const expiredEvent = this.el.dataset.expiredEvent || "decision_expired"
              const decisionId = this.el.dataset.decisionId || ""
              this.pushEvent(expiredEvent, { id: decisionId })
            }
          }
        }, 1000)
      }
    },

    _renderRemaining() {
      const remaining = Math.max(0, Math.floor((this._expiresMs - Date.now()) / 1000))
      const suffix =
        this.el.dataset.countdownSuffix !== undefined
          ? this.el.dataset.countdownSuffix
          : " remaining"
      const expiredLabel = this.el.dataset.expiredLabel || "Expired"
      const target = this.el.querySelector("[data-countdown-text]") || this.el

      target.textContent = formatCountdown(remaining, suffix, expiredLabel)
      this.el.dataset.expired = remaining <= 0 ? "true" : "false"
      return remaining
    }
  },

  ScrollIntoView: {
    mounted() {
      const trigger = this.el.dataset.scrollTrigger || ""
      this._lastTrigger = trigger
      if (trigger !== "") {
        this._scheduleScrollAndFocus()
      }
    },

    updated() {
      const trigger = this.el.dataset.scrollTrigger || ""
      if (trigger === "") {
        this._lastTrigger = ""
        return
      }
      if (trigger !== this._lastTrigger) {
        this._lastTrigger = trigger
        this._scheduleScrollAndFocus()
      }
    },

    destroyed() {
      if (this._rafId) {
        window.cancelAnimationFrame(this._rafId)
      }
    },

    _scheduleScrollAndFocus() {
      if (this._rafId) {
        window.cancelAnimationFrame(this._rafId)
      }
      this._rafId = window.requestAnimationFrame(() => {
        const behavior = prefersReducedMotion() ? "auto" : "smooth"
        this.el.scrollIntoView({ behavior, block: "nearest" })

        const target =
          this.el.querySelector("[data-autofocus]") ||
          this.el.querySelector(
            'input:not([type="hidden"]):not([disabled]), textarea:not([disabled]), select:not([disabled])'
          )

        if (target instanceof HTMLElement && isVisibleElement(target)) {
          try {
            target.focus({ preventScroll: true })
          } catch (_err) {
            target.focus()
          }
        }
      })
    }
  }
}

// ---------------------------------------------------------------------------
// Vanilla Non-LiveView Listeners (static /unlock & error pages)
// ---------------------------------------------------------------------------

document.addEventListener("click", async (event) => {
  const target = event.target instanceof Element ? event.target : null
  if (!target) return

  // 1. Static flash dismissal on non-LiveView pages (e.g. /unlock)
  const dismissBtn = target.closest("[data-static-flash-dismiss]")
  if (dismissBtn && !dismissBtn.closest("[data-phx-session]")) {
    event.preventDefault()
    const bannerId = dismissBtn.getAttribute("data-static-flash-dismiss")
    const banner =
      (bannerId && document.getElementById(bannerId)) ||
      dismissBtn.closest("[data-flash-banner]")
    if (banner) {
      banner.setAttribute("hidden", "")
      banner.remove()
    }
    return
  }

  // 2. Static copy-to-clipboard buttons on non-LiveView pages (e.g. /unlock)
  const staticCopyBtn = target.closest("[data-static-copy-text]")
  if (staticCopyBtn instanceof HTMLElement) {
    event.preventDefault()
    const text = staticCopyBtn.dataset.staticCopyText || ""
    if (!text) return
    const copied = await copyTextToClipboard(text)
    if (!copied) return

    const copiedLabel = staticCopyBtn.dataset.copiedLabel || "Copied"
    const announcement = staticCopyBtn.dataset.copiedAnnouncement || "Copied to clipboard"
    setCopiedFeedback(staticCopyBtn, copiedLabel, announcement)
    return
  }

  // 3. Password reveal toggle on /unlock
  const toggleBtn = target.closest("[data-toggle-password]")
  if (toggleBtn instanceof HTMLElement) {
    event.preventDefault()
    const inputId = toggleBtn.dataset.togglePassword
    const input = inputId ? document.getElementById(inputId) : null
    if (!(input instanceof HTMLInputElement)) return

    const revealing = input.type === "password"
    input.type = revealing ? "text" : "password"
    toggleBtn.setAttribute("aria-pressed", revealing ? "true" : "false")
    toggleBtn.setAttribute(
      "aria-label",
      revealing ? "Hide operator token" : "Show operator token"
    )
    const labelTarget = toggleBtn.querySelector("[data-toggle-label]") || toggleBtn
    labelTarget.textContent = revealing ? "Hide" : "Show"
  }
})

// ---------------------------------------------------------------------------
// LiveSocket Bootstrap
// ---------------------------------------------------------------------------

const csrfToken = document
  .querySelector("meta[name='csrf-token']")
  ?.getAttribute("content")

const liveSocket = new LiveSocket("/live", Socket, {
  longPollFallbackMs: 2500,
  params: { _csrf_token: csrfToken },
  hooks: Hooks
})

liveSocket.connect()

window.liveSocket = liveSocket
