from fastapi import FastAPI, HTTPException, Query, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Optional, List
from datetime import date, datetime
import psycopg2
from psycopg2.extras import RealDictCursor
from contextlib import contextmanager

app = FastAPI(
    title="Hotel Booking System API",
    description="REST API for hotel room booking management",
    version="1.0.0"
)

# Database configuration
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "user": "postgres",
    "password": "Ayub@123",
    "dbname": "hotel_booking_system"
}

# Pydantic Models (Request/Response Schemas)
class RoomCreate(BaseModel):
    room_number: str
    room_type: str
    price_per_night: float
    capacity: int
    status: str = "available"

class RoomResponse(BaseModel):
    room_id: int
    room_number: str
    room_type: str
    price_per_night: float
    capacity: int
    status: str
    created_at: datetime

class BookingCreate(BaseModel):
    customer_name: str
    customer_phone: str
    room_id: int
    check_in: date
    check_out: date

class BookingResponse(BaseModel):
    booking_id: int
    customer_name: str
    customer_phone: str
    room_id: int
    check_in: date
    check_out: date
    total_amount: float
    booking_status: str
    created_at: datetime

class AvailableCountResponse(BaseModel):
    success: bool
    total_available: int
    filters: dict
    timestamp: datetime

class AvailabilityByTypeResponse(BaseModel):
    room_type: str
    total_rooms: int
    available_rooms: int
    truly_available: Optional[int] = None

# Database connection manager
@contextmanager
def get_db_connection():
    conn = None
    try:
        conn = psycopg2.connect(**DB_CONFIG, cursor_factory=RealDictCursor)
        yield conn
    finally:
        if conn:
            conn.close()

# Dependency to get database connection
def get_db():
    with get_db_connection() as conn:
        yield conn

# Helper function to check room availability
def check_room_availability(room_id: int, check_in: date, check_out: date, conn):
    """Check if a specific room is available for given dates"""
    query = """
        SELECT COUNT(*) as booking_count
        FROM bookings
        WHERE room_id = %s
        AND booking_status = 'confirmed'
        AND check_in < %s
        AND check_out > %s
    """
    with conn.cursor() as cur:
        cur.execute(query, [room_id, check_out, check_in])
        result = cur.fetchone()
        return result['booking_count'] == 0

# API Endpoints

@app.get("/")
async def root():
    return {
        "message": "Hotel Booking System API",
        "endpoints": {
            "rooms": "/api/rooms",
            "bookings": "/api/bookings",
            "available_count": "/api/rooms/available/count",
            "availability_by_type": "/api/rooms/available/by-type",
            "check_availability": "/api/rooms/availability/check"
        }
    }

# ==================== ROOMS ENDPOINTS ====================

@app.get("/api/rooms", response_model=List[RoomResponse])
async def get_all_rooms(
    room_type: Optional[str] = Query(None, description="Filter by room type"),
    status: Optional[str] = Query(None, description="Filter by status"),
    db=Depends(get_db)
):
    """Get all rooms with optional filters"""
    query = "SELECT * FROM rooms WHERE 1=1"
    params = []
    
    if room_type:
        query += " AND room_type = %s"
        params.append(room_type)
    
    if status:
        query += " AND status = %s"
        params.append(status)
    
    query += " ORDER BY room_id"
    
    with db.cursor() as cur:
        cur.execute(query, params)
        rooms = cur.fetchall()
    
    return rooms

@app.get("/api/rooms/{room_id}", response_model=RoomResponse)
async def get_room(room_id: int, db=Depends(get_db)):
    """Get a specific room by ID"""
    with db.cursor() as cur:
        cur.execute("SELECT * FROM rooms WHERE room_id = %s", [room_id])
        room = cur.fetchone()
        
        if not room:
            raise HTTPException(status_code=404, detail="Room not found")
        
        return room

@app.post("/api/rooms", response_model=RoomResponse, status_code=201)
async def create_room(room: RoomCreate, db=Depends(get_db)):
    """Create a new room"""
    query = """
        INSERT INTO rooms (room_number, room_type, price_per_night, capacity, status)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING *
    """
    
    try:
        with db.cursor() as cur:
            cur.execute(query, [
                room.room_number, room.room_type, 
                room.price_per_night, room.capacity, room.status
            ])
            db.commit()
            new_room = cur.fetchone()
            return new_room
    except psycopg2.IntegrityError as e:
        db.rollback()
        raise HTTPException(status_code=400, detail="Room number already exists")

# ==================== AVAILABLE COUNT ENDPOINTS (MAIN REQUEST) ====================

@app.get("/api/rooms/available/count", response_model=AvailableCountResponse)
async def get_total_available_count(
    check_in: Optional[date] = Query(None, description="Check-in date (YYYY-MM-DD)"),
    check_out: Optional[date] = Query(None, description="Check-out date (YYYY-MM-DD)"),
    room_type: Optional[str] = Query(None, description="Filter by room type"),
    min_capacity: Optional[int] = Query(None, description="Minimum room capacity"),
    db=Depends(get_db)
):
    """
    Get total count of available rooms
    
    - **Without dates**: Returns rooms marked as 'available'
    - **With dates**: Returns rooms not booked during that period
    """
    try:
        # Validate date range
        if check_in and check_out and check_in >= check_out:
            raise HTTPException(
                status_code=400, 
                detail="Check-in date must be before check-out date"
            )
        
        with db.cursor() as cur:
            # Base query for available rooms
            if check_in and check_out:
                # Complex query: rooms not booked during date range
                query = """
                    SELECT COUNT(DISTINCT r.room_id) as total_available
                    FROM rooms r
                    WHERE r.status = 'available'
                    AND NOT EXISTS (
                        SELECT 1 FROM bookings b
                        WHERE b.room_id = r.room_id
                        AND b.booking_status = 'confirmed'
                        AND b.check_in < %s
                        AND b.check_out > %s
                    )
                """
                params = [check_out, check_in]
                
                # Add room type filter
                if room_type:
                    query += " AND r.room_type = %s"
                    params.append(room_type)
                
                # Add capacity filter
                if min_capacity:
                    query += " AND r.capacity >= %s"
                    params.append(min_capacity)
                    
            else:
                # Simple count of available rooms
                query = """
                    SELECT COUNT(*) as total_available 
                    FROM rooms 
                    WHERE status = 'available'
                """
                params = []
                
                if room_type:
                    query += " AND room_type = %s"
                    params.append(room_type)
                
                if min_capacity:
                    query += " AND capacity >= %s"
                    params.append(min_capacity)
            
            cur.execute(query, params)
            result = cur.fetchone()
            
            return AvailableCountResponse(
                success=True,
                total_available=result['total_available'],
                filters={
                    "check_in": check_in.isoformat() if check_in else None,
                    "check_out": check_out.isoformat() if check_out else None,
                    "room_type": room_type,
                    "min_capacity": min_capacity
                },
                timestamp=datetime.now()
            )
            
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ==================== DETAILED AVAILABILITY ENDPOINTS ====================

@app.get("/api/rooms/available/by-type", response_model=List[AvailabilityByTypeResponse])
async def get_available_by_type(
    check_in: Optional[date] = Query(None, description="Check-in date"),
    check_out: Optional[date] = Query(None, description="Check-out date"),
    db=Depends(get_db)
):
    """
    Get available room count grouped by room type
    """
    try:
        with db.cursor() as cur:
            if check_in and check_out:
                # Detailed availability including future bookings
                query = """
                    SELECT 
                        r.room_type,
                        COUNT(r.room_id) as total_rooms,
                        COUNT(CASE WHEN r.status = 'available' THEN 1 END) as available_rooms,
                        COUNT(CASE 
                            WHEN r.status = 'available' 
                            AND NOT EXISTS (
                                SELECT 1 FROM bookings b
                                WHERE b.room_id = r.room_id
                                AND b.booking_status = 'confirmed'
                                AND b.check_in < %s
                                AND b.check_out > %s
                            ) THEN 1 
                        END) as truly_available
                    FROM rooms r
                    GROUP BY r.room_type
                    ORDER BY r.room_type
                """
                cur.execute(query, [check_out, check_in])
            else:
                # Simple availability by status
                query = """
                    SELECT 
                        room_type,
                        COUNT(*) as total_rooms,
                        SUM(CASE WHEN status = 'available' THEN 1 ELSE 0 END) as available_rooms
                    FROM rooms
                    GROUP BY room_type
                    ORDER BY room_type
                """
                cur.execute(query)
            
            results = cur.fetchall()
            return results
            
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/api/rooms/availability/check")
async def check_multiple_rooms_availability(
    room_ids: List[int],
    check_in: date,
    check_out: date,
    db=Depends(get_db)
):
    """
    Check availability for multiple specific rooms
    """
    try:
        if check_in >= check_out:
            raise HTTPException(
                status_code=400,
                detail="Check-in date must be before check-out date"
            )
        
        results = []
        for room_id in room_ids:
            is_available = check_room_availability(room_id, check_in, check_out, db)
            results.append({
                "room_id": room_id,
                "is_available": is_available
            })
        
        return {
            "success": True,
            "check_in": check_in,
            "check_out": check_out,
            "availability": results
        }
        
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ==================== BOOKINGS ENDPOINTS ====================

@app.get("/api/bookings", response_model=List[BookingResponse])
async def get_all_bookings(
    limit: int = Query(100, le=1000),
    offset: int = Query(0, ge=0),
    db=Depends(get_db)
):
    """Get all bookings with pagination"""
    query = """
        SELECT * FROM bookings 
        ORDER BY booking_id DESC 
        LIMIT %s OFFSET %s
    """
    
    with db.cursor() as cur:
        cur.execute(query, [limit, offset])
        bookings = cur.fetchall()
        return bookings

@app.get("/api/bookings/{booking_id}", response_model=BookingResponse)
async def get_booking(booking_id: int, db=Depends(get_db)):
    """Get a specific booking by ID"""
    with db.cursor() as cur:
        cur.execute("SELECT * FROM bookings WHERE booking_id = %s", [booking_id])
        booking = cur.fetchone()
        
        if not booking:
            raise HTTPException(status_code=404, detail="Booking not found")
        
        return booking

@app.post("/api/bookings", response_model=BookingResponse, status_code=201)
async def create_booking(booking: BookingCreate, db=Depends(get_db)):
    """Create a new booking"""
    # Check if room exists
    with db.cursor() as cur:
        cur.execute("SELECT * FROM rooms WHERE room_id = %s", [booking.room_id])
        room = cur.fetchone()
        
        if not room:
            raise HTTPException(status_code=404, detail="Room not found")
        
        # Check if room is available
        is_available = check_room_availability(
            booking.room_id, booking.check_in, booking.check_out, db
        )
        
        if not is_available:
            raise HTTPException(
                status_code=400, 
                detail="Room is not available for the selected dates"
            )
        
        # Calculate total amount
        nights = (booking.check_out - booking.check_in).days
        total_amount = nights * room['price_per_night']
        
        # Create booking
        query = """
            INSERT INTO bookings 
            (customer_name, customer_phone, room_id, check_in, check_out, total_amount)
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING *
        """
        
        cur.execute(query, [
            booking.customer_name, booking.customer_phone,
            booking.room_id, booking.check_in, booking.check_out,
            total_amount
        ])
        db.commit()
        
        new_booking = cur.fetchone()
        return new_booking

@app.delete("/api/bookings/{booking_id}")
async def cancel_booking(booking_id: int, db=Depends(get_db)):
    """Cancel a booking (soft delete)"""
    query = """
        UPDATE bookings 
        SET booking_status = 'cancelled' 
        WHERE booking_id = %s 
        RETURNING booking_id
    """
    
    with db.cursor() as cur:
        cur.execute(query, [booking_id])
        db.commit()
        
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Booking not found")
        
        return {"message": "Booking cancelled successfully", "booking_id": booking_id}

# ==================== HEALTH CHECK ====================

@app.get("/health")
async def health_check(db=Depends(get_db)):
    """Health check endpoint"""
    try:
        with db.cursor() as cur:
            cur.execute("SELECT 1")
            return {"status": "healthy", "database": "connected"}
    except Exception as e:
        return {"status": "unhealthy", "database": "disconnected", "error": str(e)}

# Run with: uvicorn next_api_code:app --reload --host 0.0.0.0 --port 8000