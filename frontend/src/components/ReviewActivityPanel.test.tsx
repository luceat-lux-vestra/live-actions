import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { ReviewActivityPanel } from './ReviewActivityPanel'

const { getReviewActivity } = vi.hoisted(() => ({ getReviewActivity: vi.fn() }))
vi.mock('../api/client', () => ({ getReviewActivity }))

describe('ReviewActivityPanel', () => {
  afterEach(() => {
    cleanup()
    vi.resetAllMocks()
  })

  it('allows returning from a failed older page', async () => {
    getReviewActivity.mockImplementation((cursor: string) => cursor === '0'
      ? Promise.resolve({ activity: [], next_before_id: 9 })
      : Promise.reject(new Error('unavailable')))
    render(<ReviewActivityPanel ready refreshSignal={0} connected />)
    expect(screen.getByText(/most recently stored first/)).toBeInTheDocument()
    const next = screen.getByRole('button', { name: 'Next' })
    await waitFor(() => expect(next).toBeEnabled())
    fireEvent.click(next)
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(next).toBeDisabled()
    const previous = screen.getByRole('button', { name: 'Previous' })
    expect(previous).toBeEnabled()
    fireEvent.click(previous)
    await waitFor(() => expect(screen.getByText('Page 1')).toBeInTheDocument())
    await waitFor(() => expect(next).toBeEnabled())
    expect(previous).toBeDisabled()
  })
})
