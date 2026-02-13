#!/usr/bin/env python3
"""Generate mixed-size PDF test batch for RTM vs Microbatch benchmark."""

import argparse
import os
import uuid

from reportlab.lib import colors
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import (
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

LOREM_IPSUM = (
    "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Sed do eiusmod "
    "tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim "
    "veniam, quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea "
    "commodo consequat. Duis aute irure dolor in reprehenderit in voluptate "
    "velit esse cillum dolore eu fugiat nulla pariatur. Excepteur sint occaecat "
    "cupidatat non proident, sunt in culpa qui officia deserunt mollit anim id "
    "est laborum. Curabitur pretium tincidunt lacus. Nulla gravida orci a odio. "
    "Nullam varius, turpis et commodo pharetra, est eros bibendum elit, nec "
    "luctus magna felis sollicitudin mauris. Integer in mauris eu nibh euismod "
    "gravida. Duis ac tellus et risus vulputate vehicula. Donec lobortis risus "
    "a elit. Etiam tempor. Ut ullamcorper, ligula ut dictum pharetra, nisi nunc "
    "fringilla magna, in commodo elit erat nec turpis. Ut pharetra augue nec "
    "augue. Nam elit agna, endrerit sit amet, tincidunt ac, viverra sed, nulla."
)


def _build_page_content(styles, page_num, total_pages, include_table=False):
    """Build content elements for a single page."""
    elements = []

    header_text = f"Document Page {page_num} of {total_pages}"
    elements.append(Paragraph(header_text, styles["Heading2"]))
    elements.append(Spacer(1, 12))

    # Add several paragraphs of text to bulk up content
    for i in range(3):
        para_text = f"Section {page_num}.{i + 1}: {LOREM_IPSUM}"
        elements.append(Paragraph(para_text, styles["Normal"]))
        elements.append(Spacer(1, 8))

    if include_table:
        table_data = [
            ["Metric", "Value", "Status", "Notes"],
            ["Throughput", f"{page_num * 100} rec/s", "OK", "Within SLA"],
            ["Latency P50", f"{page_num * 5} ms", "OK", "Normal range"],
            ["Latency P99", f"{page_num * 25} ms", "WARN", "Elevated"],
            ["Error Rate", f"{0.1 * page_num}%", "OK", "Acceptable"],
            ["Queue Depth", f"{page_num * 10}", "OK", "Draining normally"],
        ]
        t = Table(table_data, colWidths=[100, 100, 80, 150])
        t.setStyle(
            TableStyle(
                [
                    ("BACKGROUND", (0, 0), (-1, 0), colors.grey),
                    ("TEXTCOLOR", (0, 0), (-1, 0), colors.whitesmoke),
                    ("ALIGN", (0, 0), (-1, -1), "CENTER"),
                    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                    ("FONTSIZE", (0, 0), (-1, 0), 10),
                    ("BOTTOMPADDING", (0, 0), (-1, 0), 12),
                    ("BACKGROUND", (0, 1), (-1, -1), colors.beige),
                    ("GRID", (0, 0), (-1, -1), 1, colors.black),
                ]
            )
        )
        elements.append(Spacer(1, 12))
        elements.append(t)

    # Add more text after table to fill out the page
    elements.append(Spacer(1, 12))
    elements.append(Paragraph(LOREM_IPSUM, styles["Normal"]))

    return elements


def generate_pdf(filepath, num_pages, include_tables=False):
    """Generate a PDF file with the specified number of pages.

    Args:
        filepath: Output file path.
        num_pages: Number of pages to generate.
        include_tables: Whether to include data tables on each page.
    """
    doc = SimpleDocTemplate(filepath, pagesize=letter)
    styles = getSampleStyleSheet()
    elements = []

    for page_num in range(1, num_pages + 1):
        page_elements = _build_page_content(
            styles, page_num, num_pages, include_table=include_tables
        )
        elements.extend(page_elements)

        if page_num < num_pages:
            elements.append(PageBreak())

    doc.build(elements)
    return os.path.getsize(filepath)


def generate_batch(output_dir, num_small=20, num_large=5, batch_id=None):
    """Generate a batch of mixed-size test PDFs.

    Args:
        output_dir: Directory to write PDFs to.
        num_small: Number of small PDFs (1-5 pages each).
        num_large: Number of large PDFs (50-200 pages each).
        batch_id: Optional batch identifier. Auto-generates UUID if not provided.

    Returns:
        dict with batch metadata and per-file info.
    """
    if batch_id is None:
        batch_id = uuid.uuid4().hex[:12]

    os.makedirs(output_dir, exist_ok=True)

    small_sizes = []
    large_sizes = []
    files = []

    # Generate small PDFs (1-5 pages, simple text)
    import random

    random.seed(42)  # Reproducible page counts

    for i in range(1, num_small + 1):
        num_pages = random.randint(1, 5)
        filename = f"batch-{batch_id}-small-{i:02d}.pdf"
        filepath = os.path.join(output_dir, filename)
        file_size = generate_pdf(filepath, num_pages, include_tables=False)
        small_sizes.append(file_size)
        files.append(
            {"filename": filename, "pages": num_pages, "size_bytes": file_size, "category": "small"}
        )
        print(
            f"Generated small PDF {i}/{num_small}: {filename} "
            f"({num_pages} pages, {_format_size(file_size)})"
        )

    # Generate large PDFs (50-200 pages, text + tables)
    for i in range(1, num_large + 1):
        num_pages = random.randint(50, 200)
        filename = f"batch-{batch_id}-large-{i:02d}.pdf"
        filepath = os.path.join(output_dir, filename)
        file_size = generate_pdf(filepath, num_pages, include_tables=True)
        large_sizes.append(file_size)
        files.append(
            {"filename": filename, "pages": num_pages, "size_bytes": file_size, "category": "large"}
        )
        print(
            f"Generated large PDF {i}/{num_large}: {filename} "
            f"({num_pages} pages, {_format_size(file_size)})"
        )

    total = num_small + num_large
    avg_small = sum(small_sizes) / len(small_sizes) if small_sizes else 0
    avg_large = sum(large_sizes) / len(large_sizes) if large_sizes else 0

    print(
        f"\nGenerated {total} PDFs total: "
        f"{num_small} small (avg {_format_size(avg_small)}), "
        f"{num_large} large (avg {_format_size(avg_large)})"
    )

    return {
        "batch_id": batch_id,
        "output_dir": output_dir,
        "num_small": num_small,
        "num_large": num_large,
        "total_files": total,
        "avg_small_bytes": int(avg_small),
        "avg_large_bytes": int(avg_large),
        "files": files,
    }


def _format_size(size_bytes):
    """Format byte count as human-readable string."""
    if size_bytes < 1024:
        return f"{size_bytes}B"
    elif size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f}KB"
    else:
        return f"{size_bytes / (1024 * 1024):.1f}MB"


def main():
    parser = argparse.ArgumentParser(
        description="Generate mixed-size PDF test batch for RTM vs Microbatch benchmark."
    )
    parser.add_argument(
        "--output-dir",
        default="benchmark/sample_pdfs",
        help="Directory to write generated PDFs (default: benchmark/sample_pdfs)",
    )
    parser.add_argument(
        "--num-small",
        type=int,
        default=20,
        help="Number of small PDFs to generate (default: 20)",
    )
    parser.add_argument(
        "--num-large",
        type=int,
        default=5,
        help="Number of large PDFs to generate (default: 5)",
    )
    parser.add_argument(
        "--batch-id",
        default=None,
        help="Batch identifier (default: auto-generated UUID)",
    )
    args = parser.parse_args()

    generate_batch(
        output_dir=args.output_dir,
        num_small=args.num_small,
        num_large=args.num_large,
        batch_id=args.batch_id,
    )


if __name__ == "__main__":
    main()
