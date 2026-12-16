package service_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/handler"
	"github.com/adityashah2701/event-booking-system/internals/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func TestFinalizePayment_BookingThatRacedEventCancel(t *testing.T) {
	ctx, store, bookingSvc, eventSvc := setupP0Deps(t)
	u, err := store.CreateUser(ctx, sqlc.CreateUserParams{Email: "fix-race-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer"})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := eventSvc.CreateEvent(ctx, u.ID, "Race", "race description", "Hall", time.Now().Add(time.Hour), []service.TierInput{{Name: "GA", PriceCents: 100, TotalSeats: 5}})
	if err != nil {
		t.Fatal(err)
	}

	// The cancel commits after the reservation read ACTIVE but before it commits.
	var b sqlc.Booking
	err = store.ExecTx(ctx, func(q *sqlc.Queries) error {
		tier, err := q.GetTicketTierForUpdate(ctx, ev.Tiers[0].ID)
		if err != nil {
			return err
		}
		if _, err := eventSvc.CancelEvent(ctx, u.ID, ev.Event.ID); err != nil {
			return err
		}
		if err := q.DecrementAvailableSeats(ctx, sqlc.DecrementAvailableSeatsParams{Quantity: 2, ID: tier.ID}); err != nil {
			return err
		}
		b, err = q.CreateBooking(ctx, sqlc.CreateBookingParams{UserID: u.ID, TierID: tier.ID, Quantity: 2, TotalCents: 200, IdemKey: uuid.NewString(), ExpiresAt: time.Now().Add(time.Minute)})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := bookingSvc.FinalizePayment(ctx, b.ID, true); err != nil {
		t.Fatal(err)
	}
	got, err := bookingSvc.GetBooking(ctx, u.ID, b.ID)
	if err != nil || got.Status != "REFUND_REQUIRED" {
		t.Fatalf("expected REFUND_REQUIRED, got %q (err=%v)", got.Status, err)
	}
	tier, err := store.GetTicketTierByID(ctx, ev.Tiers[0].ID)
	if err != nil || tier.AvailableSeats != 5 {
		t.Fatalf("expected seats released to 5, got %d (err=%v)", tier.AvailableSeats, err)
	}
}

func TestCancelEvent_RejectsStartedEvent(t *testing.T) {
	ctx, store, _, eventSvc := setupP0Deps(t)
	u, err := store.CreateUser(ctx, sqlc.CreateUserParams{Email: "fix-past-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer"})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := store.CreateEvent(ctx, sqlc.CreateEventParams{OrganizerID: u.ID, Title: "Past", Description: "already happened", Venue: "Hall", StartsAt: time.Now().Add(-48 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eventSvc.CancelEvent(ctx, u.ID, ev.ID); !errors.Is(err, domain.ErrEventAlreadyStarted) {
		t.Fatalf("expected ErrEventAlreadyStarted, got %v", err)
	}
}

func TestListMine_ReadsAuthenticatedUser(t *testing.T) {
	_, _, _, eventSvc := setupP0Deps(t)
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/", nil)
	c.Set("user_id", uuid.New()) // the key RequireAuth sets
	handler.NewEventHandler(eventSvc).ListMine(c)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
}

func TestUpdate_LengthLimitsCountCharacters(t *testing.T) {
	ctx, store, _, eventSvc := setupP0Deps(t)
	u, err := store.CreateUser(ctx, sqlc.CreateUserParams{Email: "fix-utf8-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer"})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := eventSvc.CreateEvent(ctx, u.ID, "UTF8", "utf8 description", "Hall", time.Now().Add(time.Hour), []service.TierInput{{Name: "GA", PriceCents: 100, TotalSeats: 5}})
	if err != nil {
		t.Fatal(err)
	}

	p := func(s string) *string { return &s }
	for name, tc := range map[string]struct {
		in service.UpdateEventInput
		ok bool
	}{
		"140-char title":      {service.UpdateEventInput{Title: p(strings.Repeat("क", 140))}, true},
		"141-char title":      {service.UpdateEventInput{Title: p(strings.Repeat("क", 141))}, false},
		"140-char venue":      {service.UpdateEventInput{Venue: p(strings.Repeat("क", 140))}, true},
		"4-char description":  {service.UpdateEventInput{Description: p(strings.Repeat("क", 4))}, false},
		"10-char description": {service.UpdateEventInput{Description: p(strings.Repeat("क", 10))}, true},
	} {
		if _, err := eventSvc.UpdateEvent(ctx, u.ID, ev.Event.ID, tc.in); (err == nil) != tc.ok {
			t.Errorf("%s: want ok=%v, got err=%v", name, tc.ok, err)
		}
	}
	if _, err := eventSvc.UpdateTier(ctx, u.ID, ev.Event.ID, ev.Tiers[0].ID, service.UpdateTierInput{Name: p(strings.Repeat("क", 80))}); err != nil {
		t.Errorf("80-char tier name: %v", err)
	}
}

func TestListEventBookings_Paginates(t *testing.T) {
	ctx, store, _, eventSvc := setupP0Deps(t)
	u, err := store.CreateUser(ctx, sqlc.CreateUserParams{Email: "fix-page-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer"})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := eventSvc.CreateEvent(ctx, u.ID, "Pages", "pages description", "Hall", time.Now().Add(time.Hour), []service.TierInput{{Name: "GA", PriceCents: 100, TotalSeats: 500}})
	if err != nil {
		t.Fatal(err)
	}
	// One tx, so every row gets the same created_at and the id tie-breaker is exercised.
	err = store.ExecTx(ctx, func(q *sqlc.Queries) error {
		if err := q.DecrementAvailableSeats(ctx, sqlc.DecrementAvailableSeatsParams{Quantity: 105, ID: ev.Tiers[0].ID}); err != nil {
			return err
		}
		for range 105 {
			if _, err := q.CreateBooking(ctx, sqlc.CreateBookingParams{UserID: u.ID, TierID: ev.Tiers[0].ID, Quantity: 1, TotalCents: 100, IdemKey: uuid.NewString(), ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	first, err := eventSvc.ListEventBookings(ctx, u.ID, ev.Event.ID, "", "")
	if err != nil || len(first.Bookings) != 100 || first.NextCursor == "" {
		t.Fatalf("first page: %+v (err=%v)", first, err)
	}
	second, err := eventSvc.ListEventBookings(ctx, u.ID, ev.Event.ID, "", first.NextCursor)
	if err != nil || len(second.Bookings) != 5 || second.NextCursor != "" {
		t.Fatalf("second page: %+v (err=%v)", second, err)
	}
	seen := map[uuid.UUID]bool{}
	for _, b := range append(first.Bookings, second.Bookings...) {
		seen[b.ID] = true
	}
	if len(seen) != 105 {
		t.Fatalf("expected 105 distinct bookings across pages, got %d", len(seen))
	}
	if _, err := eventSvc.ListEventBookings(ctx, u.ID, ev.Event.ID, "", "garbage"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for a bad cursor, got %v", err)
	}
}

func TestUpdateEvent_RejectsReschedulingStartedEvent(t *testing.T) {
	ctx, store, _, eventSvc := setupP0Deps(t)
	u, err := store.CreateUser(ctx, sqlc.CreateUserParams{Email: "fix-resched-" + uuid.NewString() + "@test.com", PasswordHash: "hash", Role: "organizer"})
	if err != nil {
		t.Fatal(err)
	}
	ev, err := store.CreateEvent(ctx, sqlc.CreateEventParams{OrganizerID: u.ID, Title: "Past", Description: "already happened", Venue: "Hall", StartsAt: time.Now().Add(-48 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}

	future := time.Now().Add(48 * time.Hour)
	if _, err := eventSvc.UpdateEvent(ctx, u.ID, ev.ID, service.UpdateEventInput{StartsAt: &future}); !errors.Is(err, domain.ErrEventAlreadyStarted) {
		t.Fatalf("expected ErrEventAlreadyStarted, got %v", err)
	}
	title := "Past, corrected"
	if _, err := eventSvc.UpdateEvent(ctx, u.ID, ev.ID, service.UpdateEventInput{Title: &title}); err != nil {
		t.Fatalf("editing other fields of a past event should still work: %v", err)
	}
}
