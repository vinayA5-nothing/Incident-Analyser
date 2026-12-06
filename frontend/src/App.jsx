import { useEffect, useState } from 'react'

const BURST_SECONDS = 60
const API = 'http://localhost:8080'
const keyOf = (a) => `${a.service}@${a.windowStart}`

// Combine two lists, keeping the first occurrence of each alert.
function mergeUnique(first, second) {
  const seen = new Set()
  const result = []
  for (const a of [...first, ...second]) {
    const key = keyOf(a)
    if (!seen.has(key)) {
      seen.add(key)
      result.push(a)
    }
  }
  return result
}

// Turn a failed burst request into a message a person can act on.
function burstErrorText(networkFailed, status) {
  if (networkFailed) {
    return "Can't reach the Spring app. Make sure it's running on port 8080, then try again."
  }
  if (status === 404) {
    return "The request didn't reach the Spring app. Stop 'npm run dev' with Ctrl+C, start it again, then reload this page."
  }
  if (status >= 500) {
    return 'The Spring app hit an error while starting the burst. Check its console window for details.'
  }
  return `The burst could not start (error ${status}). Please try again.`
}

function AlertCard({ alert }) {
  return (
    <div className="alert">
      <h2>{alert.service} · {(alert.errorRate * 100).toFixed(1)}% errors</h2>
      <div>{alert.summary}</div>
      <div><span className="label">Likely cause:</span> {alert.likelyCause}</div>
      <div><span className="label">Suggested action:</span> {alert.suggestedAction}</div>
      <div className="meta">Window {alert.windowStart} to {alert.windowEnd}</div>
    </div>
  )
}

export default function App() {
  const [alerts, setAlerts] = useState([])
  const [status, setStatus] = useState('Connecting...')
  const [cooldown, setCooldown] = useState(0)
  const [message, setMessage] = useState({ text: '', isError: false })

  // Load past alerts and listen for live ones.
  useEffect(() => {
    let active = true

    fetch(`${API}/alerts`)
      .then((r) => {
        if (!r.ok) throw new Error(`status ${r.status}`)
        return r.json()
      })
      .then((history) => {
        if (active) setAlerts((prev) => mergeUnique(prev, history))
      })
      .catch(() => {
        if (active) {
          setMessage({
            text: "Couldn't load past alerts. Make sure the Spring app is running on port 8080.",
            isError: true,
          })
        }
      })

    const source = new EventSource(`${API}/alerts/stream`)
    source.onopen = () => setStatus('Live')
    source.onerror = () => setStatus('Live updates paused, reconnecting...')
    source.addEventListener('alert', (e) => {
      const alert = JSON.parse(e.data)
      setAlerts((prev) => mergeUnique([alert], prev))
    })

    return () => {
      active = false
      source.close()
    }
  }, [])

  // Count down once per second while the button is disabled.
  useEffect(() => {
    if (cooldown === 0) return
    const timer = setTimeout(() => setCooldown((c) => c - 1), 1000)
    return () => clearTimeout(timer)
  }, [cooldown])

  async function triggerBurst() {
    let res
    try {
      res = await fetch(`${API}/simulate/burst?millis=${BURST_SECONDS * 1000}`, { method: 'POST' })
    } catch {
      setMessage({ text: burstErrorText(true, null), isError: true })
      return
    }

    if (!res.ok) {
      setMessage({ text: burstErrorText(false, res.status), isError: true })
      return
    }

    setCooldown(BURST_SECONDS)
    setMessage({
      text: `Burst started at ${new Date().toLocaleTimeString()}. Payments will fail for ${BURST_SECONDS} seconds.`,
      isError: false,
    })
  }

  const running = cooldown > 0

  return (
    <main>
      <h1>Incident Analyzer</h1>
      <div className="toolbar">
        <span className={`status ${status === 'Live' ? 'live' : ''}`}>{status}</span>
        <button onClick={triggerBurst} disabled={running}>
          {running ? `Burst running (${cooldown}s)` : `Trigger ${BURST_SECONDS}s payments burst`}
        </button>
      </div>
      {message.text && (
        <p className={message.isError ? 'message error' : 'message'}>{message.text}</p>
      )}
      {alerts.length === 0 && <p className="empty">No alerts yet.</p>}
      {alerts.map((a) => (
        <AlertCard key={keyOf(a)} alert={a} />
      ))}
    </main>
  )
}